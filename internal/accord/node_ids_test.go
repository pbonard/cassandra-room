package accord

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCanonicalCoordinator: a transaction id of the older form names its
// coordinator by address; the topologies name nodes by host id. Mapped
// through Config.Canonical (as of the transaction's epoch), a privileged
// transaction's coordinator is found among its shard's replicas: its fast
// quorum, as a recovery judges it, is the privileged one it was decided
// with, and its coordinator's liveness is that of the node.
func TestCanonicalCoordinator(t *testing.T) {
	shard := &Shard{Nodes: []NodeID{"host-a", "host-b", "host-c"}}
	require.NotEqual(t, shard.fastQuorum(), shard.privilegedFastQuorum(), "the test needs quorums that differ")
	legacy := TxnID{Timestamp: Timestamp{Epoch: 7, HLC: 1, Node: "10.0.0.1:7000"}, Kind: Write, Privileged: true}
	current := TxnID{Timestamp: Timestamp{Epoch: 9, HLC: 2, Node: "host-b"}, Kind: Write, Privileged: true}

	var asked []int64
	n := &Node{cfg: Config{
		ID: "host-c",
		Canonical: func(id NodeID, epoch int64) NodeID {
			asked = append(asked, epoch)
			if id == "10.0.0.1:7000" {
				return "host-a"
			}
			return id
		},
		Alive: func(id NodeID) bool { return id == "host-a" },
	}}
	require.Equal(t, NodeID("host-a"), n.coordinator(legacy))
	require.Equal(t, []int64{7}, asked, "mapped as of the transaction's epoch")
	require.Equal(t, NodeID("host-b"), n.coordinator(current))
	require.Equal(t, shard.privilegedFastQuorum(), n.fastQuorumOf(legacy)(shard))
	require.Equal(t, shard.privilegedFastQuorum(), n.fastQuorumOf(current)(shard))
	require.True(t, n.alive(n.coordinator(legacy)), "the legacy coordinator is the live host-a")

	// Without the mapping, the address is no replica: the wrong quorum.
	bare := &Node{cfg: Config{ID: "host-c"}}
	require.Equal(t, shard.fastQuorum(), bare.fastQuorumOf(legacy)(shard))
}

// TestPrivilegedSwitch: Config.Privileged turns the privileged coordinator
// path off for new transactions (while a node of an older version may
// recover them).
func TestPrivilegedSwitch(t *testing.T) {
	allowed := false
	key := Key{Token: 1, ID: "k"}
	n := &Node{cfg: Config{ID: "host-a", Privileged: func() bool { return allowed }}, clock: NewClock(nil), latest: 1,
		topos: map[int64]*Topology{1: {Epoch: 1, Nodes: []NodeID{"host-a"}, Replicas: func(Key) []NodeID { return []NodeID{"host-a"} }}}}
	require.True(t, n.votesOn(key, 1), "a replica of the key")
	require.False(t, n.newTxnID(Write, key).Privileged)
	allowed = true
	require.True(t, n.newTxnID(Write, key).Privileged)
	n.cfg.NoPrivilegedCoordinator = true
	require.False(t, n.newTxnID(Write, key).Privileged)
}

// TestSyncPointCoverCached: a node keeping thousands of finished sync points
// over the same ranges (the epoch synchronisations a stuck node retried for
// hours) splits each range by its replicas once per topology and bounds,
// not once per record: per record, every sweep allocated gigabytes in
// seconds and the node was killed for its memory at every start.
func TestSyncPointCoverCached(t *testing.T) {
	c := newSimCluster(t, 1, 1, 1)
	n := c.node(0)
	calls := 0
	whole := func(p string) Range { return Range{Prefix: p, Lo: math.MinInt64, Hi: math.MaxInt64} }
	n.SetTopology(&Topology{Epoch: 2, Nodes: c.ids, Replicas: c.replicas,
		RangeReplicas: func(r Range) []RangeShard {
			calls++
			mid := r.Lo/2 + r.Hi/2
			return []RangeShard{{Range: Range{Prefix: r.Prefix, Lo: r.Lo, Hi: mid}, Nodes: c.ids}, {Range: Range{Prefix: r.Prefix, Lo: mid + 1, Hi: r.Hi}, Nodes: c.ids}}
		}})
	n.synced.Store(2)
	s := n.s.all[0]
	s.mu.Lock()
	// A bound elsewhere: the sync points are not covered, and stay.
	s.redundant = addBound(s.redundant, whole("other"), Timestamp{Epoch: 2, HLC: 1 << 40, Node: "n0"})
	s.covers = nil
	ranges := []Range{whole("t1"), whole("t2"), whole("t3")}
	for i := 0; i < 5000; i++ {
		id := TxnID{Timestamp: Timestamp{Epoch: 2, HLC: int64(i + 1), Node: "n0"}, Kind: SyncPoint}
		cmd := s.get(id)
		cmd.Txn = &Txn{Kind: SyncPoint, Ranges: ranges}
		cmd.Status = Invalidated
	}
	calls = 0
	s.forgetLocked()
	s.forgetLocked()
	// The progress log cleans records up one by one too.
	now := n.cfg.Now()
	for _, cmd := range s.cmds {
		s.cleanupLocked(cmd, now)
	}
	kept := len(s.cmds)
	s.mu.Unlock()
	require.Equal(t, 5000, kept)
	require.LessOrEqual(t, calls, len(ranges), "ranges split %d times for 5000 records over %d ranges", calls, len(ranges))
}
