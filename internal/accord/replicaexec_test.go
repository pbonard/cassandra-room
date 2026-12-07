package accord

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func blindTxn(t *testing.T, k Key, v int) *Txn {
	b, err := json.Marshal(listUpdate{Appends: map[string]int{keyString(k): v}})
	require.NoError(t, err)
	return &Txn{Kind: Write, Keys: []Key{k}, Update: b, Blind: true}
}

// decliningAgent cannot execute anything on its replica (as a node
// without the transaction's schema).
type decliningAgent struct{ listAgent }

func (decliningAgent) ExecuteAtReplica(*Txn, Timestamp) (Writes, []byte, bool, error) {
	return nil, nil, false, nil
}

// TestReplicaExecution: an uncontended single-key blind write is executed
// by each replica, at its TxnID's HLC, with no read, DecideUniqueHlc or
// Apply round; one that is not blind, or whose dependencies have not all
// applied at a fast voter, goes the usual way.
func TestReplicaExecution(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	k := c.keys[0]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n0 := c.node(0)
	applied := func(n int) func() bool {
		return func() bool {
			for _, id := range c.ids {
				c.stores[id].mu.Lock()
				l := len(c.stores[id].data[keyString(k)])
				c.stores[id].mu.Unlock()
				if l < n {
					return false
				}
			}
			return true
		}
	}
	for v := 1; v <= 3; v++ {
		out, err := n0.Coordinate(ctx, blindTxn(t, k, v))
		require.NoError(t, err)
		var res listResult
		require.NoError(t, json.Unmarshal(out, &res))
		// Uncontended: the next one's dependency applied everywhere.
		require.Eventually(t, applied(v), 5*time.Second, time.Millisecond)
	}
	_, err := n0.Coordinate(ctx, appendTxn(t, k, 4)) // reads the key
	require.NoError(t, err)
	c.settle()
	require.EqualValues(t, 3, n0.Stats().ReplicaExecuted)
	var executed int64
	for i := range 3 {
		executed += c.node(i).Stats().ExecutedHere
	}
	require.EqualValues(t, 9, executed)
	for _, id := range c.ids {
		l := c.stores[id].data[keyString(k)]
		require.Len(t, l, 4)
		for i, e := range l {
			require.Equal(t, i+1, e.Value)
		}
		require.Equal(t, c.stores[c.ids[0]].data[keyString(k)], l)
	}
}

// TestReplicaExecutionDeclined: a replica that cannot compute the writes
// itself stays stable, and its progress log fetches the outcome another
// replica computed.
func TestReplicaExecutionDeclined(t *testing.T) {
	c := newSimClusterWith(t, 3, 3, 1, map[NodeID]Agent{"n2": decliningAgent{}}, simCommandStores)
	k := c.keys[0]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	txn := blindTxn(t, k, 7)
	n0 := c.node(0)
	_, err := n0.Coordinate(ctx, txn)
	require.NoError(t, err)
	require.EqualValues(t, 1, n0.Stats().ReplicaExecuted)
	require.Eventually(t, func() bool {
		c.stores["n2"].mu.Lock()
		defer c.stores["n2"].mu.Unlock()
		return len(c.stores["n2"].data[keyString(k)]) == 1
	}, 10*time.Second, 10*time.Millisecond)
	require.Zero(t, c.node(2).Stats().ExecutedHere)
	require.Equal(t, c.stores["n0"].data[keyString(k)], c.stores["n2"].data[keyString(k)])
}

// TestReplicaExecutionHLCPreempted: the write HLC a replica-executing
// coordinator commits at ballot zero is refused by a replica that promised
// a recovery's ballot first (the recovery decides the HLC), and the
// coordinator learns it was preempted.
func TestReplicaExecutionHLCPreempted(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	k := c.keys[0]
	ctx := context.Background()
	n0, n1 := c.node(0), c.node(1)
	txn := blindTxn(t, k, 1)
	id := n0.newTxnID(Write)
	var pr preAcceptReply
	require.NoError(t, n0.send(ctx, "n1", mPreAccept, &preAcceptReq{ID: id, Txn: txn}, &pr))
	require.True(t, pr.Ready)
	ballot := Ballot{Epoch: 1, HLC: n1.clock.Next(0), Node: "n2"}
	rr := handle[recoverReply](t, ctx, n1, "n2", mRecover, &recoverReq{ID: id, Ballot: ballot, Txn: txn, Keys: txn.Keys})
	require.Equal(t, ok, rr.Outcome)
	cr := handle[commitReply](t, ctx, n1, "n0", mCommit, &commitReq{ID: id, ExecuteAt: id.Timestamp, Deps: Deps{}, Txn: txn, Keys: txn.Keys,
		UniqueHLC: id.HLC})
	require.Equal(t, rejectedBallot, cr.Outcome)
	require.Zero(t, c.command(1, id).UniqueHLC)
}

// TestReplicaExecutionBootstrapFloor: a replica whose data for the key was
// streamed in with writes up to some HLC (its bootstrap point's) is not
// Ready for a blind write with a lower TxnID HLC: writing there would lose
// to the streamed cells, as the read path's write HLC floor avoids.
func TestReplicaExecutionBootstrapFloor(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	k := c.keys[0]
	n := c.node(1)
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n0"}, Kind: Write}
	require.NoError(t, n.s.setBootstrapped(BootstrapPoints{{R: Range{Prefix: "k", Lo: k.Token, Hi: k.Token},
		TS: Timestamp{Epoch: 1, HLC: 1, Node: "x"}, MaxHLC: id.HLC + 1_000}}))
	r, err := n.s.preAccept(&preAcceptReq{ID: id, Txn: blindTxn(t, k, 1)})
	require.NoError(t, err)
	require.False(t, r.Ready)
}
