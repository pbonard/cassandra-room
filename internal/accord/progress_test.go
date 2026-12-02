package accord

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// liveEntries returns the progress log's live entries (not stale).
func liveEntries(s *store) []progressEntry {
	var out []progressEntry
	for _, e := range s.progress {
		if c := s.cmds[e.id]; c != nil && c.dueAt.Equal(e.at) {
			out = append(out, e)
		}
	}
	return out
}

// TestProgressQueueOnlyDue: once its transactions are applied and durable,
// a node's progress log looks at none of them again until they are due for
// truncation (no scan of every command per tick), and then truncates them.
func TestProgressQueueOnlyDue(t *testing.T) {
	simTest(t, func(t *testing.T) {
		c := newSimCluster(t, 3, 3, 1)
		k := c.keys[0]
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		const txns = 50
		var ids []TxnID
		for i := range txns {
			_, err := c.node(i%3).Coordinate(ctx, appendTxn(t, k, i))
			require.NoError(t, err)
		}
		time.Sleep(5 * time.Second) // durable everywhere
		synctest.Wait()
		start := time.Now()
		for i := range c.ids {
			seen := map[TxnID]bool{}
			for _, s := range c.node(i).s.all {
				s.mu.Lock()
				for id, cmd := range s.cmds {
					if id.Kind == Write {
						require.Equal(t, Applied, cmd.Status, "%s on %s", id, c.ids[i])
						require.True(t, cmd.Durable, "%s on %s", id, c.ids[i])
						if !seen[id] {
							seen[id] = true
							ids = append(ids, id)
						}
					}
				}
				for _, e := range liveEntries(s) {
					cmd := s.cmds[e.id]
					if cmd.ID.Kind == Write {
						// Next looked at for truncation, RetainApplied (an
						// hour here) after it applied.
						require.False(t, e.at.Before(cmd.appliedAt.Add(time.Hour)), "%s due at %s", e.id, e.at)
					}
				}
				s.mu.Unlock()
			}
		}
		require.Len(t, ids, 3*txns)
		time.Sleep(time.Hour - time.Since(start) + time.Second)
		synctest.Wait()
		for i := range c.ids {
			for _, s := range c.node(i).s.all {
				s.mu.Lock()
				for id, cmd := range s.cmds {
					if id.Kind == Write {
						require.Equal(t, Truncated, cmd.Status, "%s on %s", id, c.ids[i])
					}
				}
				s.mu.Unlock()
			}
		}
	})
}

// TestEnsureDurableSendsOutcomeOnlyWhereMissing: a transaction applied at
// two of three replicas, whose coordinator stopped before telling the
// third: the progress log asks every replica with a minimal Apply and
// sends the full outcome only to the one without it.
func TestEnsureDurableSendsOutcomeOnlyWhereMissing(t *testing.T) {
	simTest(t, func(t *testing.T) {
		c := newSimCluster(t, 3, 3, 1)
		k := c.keys[0]
		n1 := c.node(1)
		id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n1.clock.Next(0), Node: "n1"}, Kind: Write}
		w, err := json.Marshal(7)
		require.NoError(t, err)
		req := &applyReq{ID: id, ExecuteAt: id.Timestamp, Deps: Deps{}, Txn: appendTxn(t, k, 7), Writes: Writes{keyString(k): w}}
		for _, i := range []int{0, 1} {
			_, err := c.node(i).s.apply(context.Background(), req)
			require.NoError(t, err)
		}
		full, minimal := map[NodeID]int{}, map[NodeID]int{}
		c.net.mu.Lock()
		c.net.observe = func(_, to NodeID, payload []byte) {
			var env envelope
			var r applyReq
			if json.Unmarshal(payload, &env) != nil || env.T != mApply || json.Unmarshal(env.B, &r) != nil || r.ID != id {
				return
			}
			if r.Minimal {
				minimal[to]++
			} else {
				full[to]++
			}
		}
		c.net.mu.Unlock()
		c.crash(1)
		c.start(1)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		for i := range c.ids {
			s, _ := c.status(i, id)
			require.Equal(t, Applied, s, c.ids[i])
			n := c.node(i)
			durable := n.durableEverywhere(id)
			require.True(t, durable, "%s knows it durable", c.ids[i])
		}
		c.net.mu.Lock()
		defer c.net.mu.Unlock()
		require.Positive(t, full["n2"], "n2 got the outcome")
		require.Zero(t, full["n0"]+full["n1"], "the replicas that had it were sent only the id (%v)", full)
		require.Positive(t, minimal["n0"]+minimal["n1"])
	})
}
