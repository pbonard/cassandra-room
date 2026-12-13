package accord

import (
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
