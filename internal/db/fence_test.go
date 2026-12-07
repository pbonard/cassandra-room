package db

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/pbonard/cassandra-room/internal/cluster"
	"github.com/stretchr/testify/require"
)

// TestFence: requests planned before the fence's epoch are refused; a
// drain waits for the ones admitted before it advanced, not later ones.
func TestFence(t *testing.T) {
	var f fence
	f.advance(5, nil)
	_, err := f.enter(4)
	require.True(t, isBehind(err), "planned before the placements: refused")
	doneUnfenced, err := f.enter(0)
	require.NoError(t, err, "hints and streaming are not fenced")
	doneUnfenced()

	old, err := f.enter(5)
	require.NoError(t, err)
	f.advance(6, nil)
	later, err := f.enter(6)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	require.Error(t, f.drain(ctx), "a request of epoch 5 is in progress")
	cancel()
	old()
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	require.NoError(t, f.drain(ctx), "requests of the current placements do not hold it up")
	cancel()
	later()
}

// TestBarrierGroups: a barrier needs, of each moving range's old and new
// owners, one more than may be left out of a quorum of them (per data
// center under NetworkTopologyStrategy); ranges that do not move need
// nothing.
func TestBarrierGroups(t *testing.T) {
	var nodes []cluster.Node
	for i := range 4 {
		nodes = append(nodes, cluster.Node{Addr: fmt.Sprint("n", i), HostID: fmt.Sprint("h", i), Status: cluster.StatusNormal, DataCenter: "dc1", Tokens: cluster.RandomTokens(8)})
	}
	schema := func(repl map[string]string, nodes []cluster.Node) *Schema {
		s := &Schema{Nodes: map[string]*cluster.Node{}, Keyspaces: map[string]*Keyspace{"ks": {Name: "ks", Replication: repl}}}
		for i := range nodes {
			s.Nodes[nodes[i].HostID] = &nodes[i]
		}
		return s
	}
	simple := func(rf int) map[string]string {
		return map[string]string{"class": "SimpleStrategy", "replication_factor": fmt.Sprint(rf)}
	}
	require.Empty(t, barrierGroups(schema(simple(3), nodes), ""), "nothing moves")

	leaving := append([]cluster.Node(nil), nodes...)
	leaving[1].Status = cluster.StatusLeaving
	for rf, need := range map[int]int{1: 1, 2: 1, 3: 2} {
		gs := barrierGroups(schema(simple(rf), leaving), "")
		require.NotEmpty(t, gs)
		for _, g := range gs {
			require.Len(t, g.hosts, rf)
			require.Equal(t, need, g.need, "RF %d", rf)
		}
	}
	nts := map[string]string{"class": "NetworkTopologyStrategy", "dc1": "3"}
	for _, g := range barrierGroups(schema(nts, leaving), "") {
		require.Equal(t, 2, g.need)
	}
}

// TestClusterFencedCoordinator: a node cut off from the metadata log while
// a node joins (paused, or partitioned, not crashed) is not waited for by
// the join's barriers, since a quorum of each moving range answered; when
// it coordinates afterwards with the placements from before the join, the
// replicas refuse its requests instead of letting it write to and read
// from the old owners; once it can reach the log again, it catches up and
// its requests succeed.
func TestClusterFencedCoordinator(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(100 * time.Millisecond)
	for i := 0; i < 50; i++ {
		c.ok(0, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	const stale = 2
	c.nodes[stale].proxy.m.SetBlocked(func(v cluster.Verb) bool {
		return v == cluster.VerbMetadataFetch || v == cluster.VerbMetadataPush || v == cluster.VerbMetadataSync
	})
	before := c.nodes[stale].schema.Load().Epoch

	n := c.add()
	start := time.Now()
	c.start(n)
	require.Less(t, time.Since(start), 20*time.Second, "the barriers do not wait for the node cut off")
	require.Equal(t, cluster.StatusNormal, c.nodes[0].schema.Load().Nodes[c.nodes[n].local.HostID].Status)
	require.Equal(t, before, c.nodes[stale].schema.Load().Epoch, "still behind")

	// Keys whose replicas the join changed, and keys whose replicas it did
	// not: only the former are fenced.
	oldPl, newPl := c.nodes[stale].proxy.place.Load(), c.nodes[0].proxy.place.Load()
	repl := c.nodes[0].schema.Load().Keyspaces["ks"].Replication
	moved := func(k int) bool {
		tok := Token(binary.BigEndian.AppendUint32(nil, uint32(k)))
		r1, w1 := oldPl.owners(repl, tok)
		r2, w2 := newPl.owners(repl, tok)
		return !slices.Equal(r1, r2) || !slices.Equal(w1, w2)
	}
	pick := func(from int, want bool) int {
		for k := from; k < from+10000; k++ {
			if moved(k) == want {
				return k
			}
		}
		return -1
	}
	movedRead, movedWrite := pick(0, true), pick(1000, true)
	require.True(t, movedRead >= 0 && movedRead < 50 && movedWrite >= 0, "the join moves some ranges")

	res := c.exec(stale, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", movedWrite, "stale")
	require.Implements(t, (*message.Error)(nil), res, "a write planned with the old placements of a moved range is refused")
	res = c.exec(stale, quorum, "SELECT v FROM ks.kv WHERE k = ?", movedRead)
	require.Implements(t, (*message.Error)(nil), res, "so is a read")
	if k := pick(0, false); k >= 0 && k < 50 {
		// The placements of this key's range did not change: the stale
		// coordinator's requests are as good as anyone's.
		require.Equal(t, []string{fmt.Sprint("v", k)}, c.values(stale, quorum, "SELECT v FROM ks.kv WHERE k = ?", k))
		kw := pick(2000, false)
		c.ok(stale, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", kw, "unfenced")
		require.Equal(t, before, c.nodes[stale].schema.Load().Epoch, "served without catching up")
		require.Equal(t, []string{"unfenced"}, c.values(n, quorum, "SELECT v FROM ks.kv WHERE k = ?", kw))
	} else {
		t.Log("every range moved: no unfenced key to check")
	}

	c.nodes[stale].proxy.m.SetBlocked(nil)
	kw := pick(3000, true)
	c.ok(stale, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", kw, "caught up")
	require.Greater(t, c.nodes[stale].schema.Load().Epoch, before, "it caught up when refused")
	require.Equal(t, []string{"caught up"}, c.values(n, quorum, "SELECT v FROM ks.kv WHERE k = ?", kw))
	require.Equal(t, []string{fmt.Sprint("v", movedRead)}, c.values(stale, quorum, "SELECT v FROM ks.kv WHERE k = ?", movedRead))
}

// TestRangeEpochs checks the ring of epochs against a brute force model:
// marks of wrapping and non-wrapping ranges, laid over each other.
func TestRangeEpochs(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := 0; trial < 200; trial++ {
		var r *rangeEpochs
		type mark struct {
			s, e  int64
			epoch int64
		}
		var marks []mark
		for e := int64(1); e <= int64(1+rng.IntN(6)); e++ {
			var ms [][2]int64
			for range 1 + rng.IntN(3) {
				a, b := rng.Int64N(101)-50, rng.Int64N(101)-50
				ms = append(ms, [2]int64{a, b})
				marks = append(marks, mark{a, b, e})
			}
			r = r.with(ms, e)
		}
		model := func(tok int64) int64 {
			ep := int64(0)
			for _, m := range marks {
				if containsToken(m.s, m.e, tok) {
					ep = max(ep, m.epoch)
				}
			}
			return ep
		}
		for tok := int64(-60); tok <= 60; tok++ {
			require.Equal(t, model(tok), r.at(tok), "token %d", tok)
		}
		require.Equal(t, model(math.MaxInt64), r.at(math.MaxInt64))
		require.Equal(t, model(math.MinInt64+1), r.at(math.MinInt64+1))
		for range 50 {
			lo := rng.Int64N(121) - 60
			hi := lo + rng.Int64N(61-lo)
			want := int64(0)
			for tok := lo; tok <= hi; tok++ {
				want = max(want, model(tok))
			}
			require.Equal(t, want, r.maxIn(lo, hi), "[%d, %d]", lo, hi)
		}
	}
}

// TestChangedRanges checks that a join marks the ranges whose owners it
// changes, and only those, per keyspace: a keyspace whose replicas
// include every node before and after still changes where the new node
// takes a place; a keyspace with RF 1 changes only where the new node
// takes ownership.
func TestChangedRanges(t *testing.T) {
	var nodes []cluster.Node
	for i := range 4 {
		nodes = append(nodes, cluster.Node{Addr: fmt.Sprint("n", i), HostID: fmt.Sprint("h", i), Status: cluster.StatusNormal, DataCenter: "dc1", Tokens: cluster.RandomTokens(8)})
	}
	schema := func(nodes []cluster.Node) *Schema {
		s := &Schema{Nodes: map[string]*cluster.Node{}, Keyspaces: map[string]*Keyspace{
			"one":   {Name: "one", Replication: map[string]string{"class": "SimpleStrategy", "replication_factor": "1"}},
			"three": {Name: "three", Replication: map[string]string{"class": "SimpleStrategy", "replication_factor": "3"}},
		}}
		for i := range nodes {
			s.Nodes[nodes[i].HostID] = &nodes[i]
		}
		return s
	}
	before := placementOf(schema(nodes[:3]))
	joining := slices.Clone(nodes)
	joining[3].Status = cluster.StatusJoining
	after := placementOf(schema(joining))
	changed := changedRanges(before, after)
	for _, ks := range []string{"one", "three"} {
		var re *rangeEpochs
		re = re.with(changed[ks], 7)
		repl := after.repl[ks]
		marked, unmarked := 0, 0
		for range 2000 {
			tok := int64(rand.Uint64())
			r1, w1 := before.owners(repl, tok)
			r2, w2 := after.owners(repl, tok)
			same := slices.Equal(r1, r2) && slices.Equal(w1, w2)
			if same {
				unmarked++
				require.Zero(t, re.at(tok), "%s: token %d did not move", ks, tok)
			} else {
				marked++
				require.Equal(t, int64(7), re.at(tok), "%s: token %d moved", ks, tok)
			}
		}
		require.Positive(t, marked, ks)
		require.Positive(t, unmarked, ks)
	}
}

// TestFenceConcurrent: whatever the interleaving of requests with the
// fence advancing, once a drain for epoch k returns, no request planned
// before k is in progress.
func TestFenceConcurrent(t *testing.T) {
	var f fence
	f.advance(1, nil)
	var drained atomic.Int64 // the epoch drained up to
	var violations atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				// Some behind, some current (never 0: not fenced).
				e := max(1, drained.Load()-1+int64((i+w)%3))
				done, err := f.enter(e)
				if err != nil {
					continue
				}
				for range 3 {
					if drained.Load() > e {
						violations.Add(1)
					}
					runtime.Gosched()
				}
				done()
			}
		}()
	}
	for k := int64(2); k < 300; k++ {
		f.advance(k, nil)
		require.NoError(t, f.drain(context.Background()))
		drained.Store(k)
	}
	close(stop)
	wg.Wait()
	require.Zero(t, violations.Load())
}

// TestFenceAdvanceWhileEntering: a request checked against the fence
// before it advances, but counted after the drain that followed, is
// checked again and refused.
func TestFenceAdvanceWhileEntering(t *testing.T) {
	var f fence
	f.advance(5, nil)
	fenceEnterHook = func() {
		fenceEnterHook = nil
		f.advance(6, nil)
		require.NoError(t, f.drain(context.Background()), "nothing counted yet")
	}
	t.Cleanup(func() { fenceEnterHook = nil })
	_, err := f.enter(5)
	require.True(t, isBehind(err), "checked again against the new fence: %v", err)
}
