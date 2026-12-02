package accord

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// command returns a node's state of a transaction, merged over its
// command stores as a status reply is.
func (c *simCluster) command(i int, id TxnID) *Command {
	n := c.node(i)
	if len(n.s.holding(id)) == 0 {
		return nil
	}
	st, _, _ := n.cmdStatus(id)
	r := n.s.checkStatus(id, nil)
	return &Command{ID: id, Status: st, ExecuteAt: r.ExecuteAt, UniqueHLC: r.UniqueHLC, Deps: r.Deps, Scope: r.Scope, Txn: r.Txn, Keys: r.Keys}
}

// TestPartialDeps: a replica is sent, and keeps, the dependencies of the
// keys it replicates only, with the keys they cover; a replica of every
// key keeps them all.
func TestPartialDeps(t *testing.T) {
	c := newSimCluster(t, 5, 3, 4)
	k0, k3 := c.keys[0], c.keys[3] // n0 n1 n2, and n3 n4 n0
	ctx := context.Background()
	for i := range 3 {
		_, err := c.node(1).Coordinate(ctx, appendTxn(t, k0, 10+i))
		require.NoError(t, err)
		_, err = c.node(3).Coordinate(ctx, appendTxn(t, k3, 20+i))
		require.NoError(t, err)
	}
	txn := transferTxn(t, k0, k3)
	n0 := c.node(0)
	id := n0.newTxnID(Write)
	_, err := n0.coordinate(ctx, id, txn)
	require.NoError(t, err)
	c.settle()
	for i, want := range map[int][]Key{0: nil, 1: {k0}, 2: {k0}, 3: {k3}, 4: {k3}} {
		cmd := c.command(i, id)
		require.NotNil(t, cmd, "n%d", i)
		require.Equal(t, Applied, cmd.Status)
		require.Equal(t, want, cmd.Scope, "n%d", i)
		for ks := range cmd.Deps {
			k, _ := parseKeyString(ks)
			require.True(t, covers(want, k), "n%d holds dependencies of %s", i, ks)
		}
		for _, k := range []Key{k0, k3} {
			if covers(want, k) {
				require.Len(t, cmd.Deps[keyString(k)], 3, "n%d %s", i, keyString(k))
			}
		}
	}
}

// TestRecoverPartialCommit: a transaction committed at one shard only (its
// coordinator stopped after committing to one replica of k0) is recovered
// by a quorum that sees the decision on k0 only. The dependencies of k3,
// which no reply holds, are computed again by the replicas of k3 at the
// decided timestamp (LatestDeps.withCommitted), not left empty.
func TestRecoverPartialCommit(t *testing.T) {
	c := newSimCluster(t, 5, 3, 4)
	k0, k3 := c.keys[0], c.keys[3]
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := range 2 {
		_, err := c.node(1).Coordinate(ctx, appendTxn(t, k0, 10+i))
		require.NoError(t, err)
		_, err = c.node(3).Coordinate(ctx, appendTxn(t, k3, 20+i))
		require.NoError(t, err)
	}
	c.settle()
	txn := transferTxn(t, k0, k3)
	n0 := c.node(0)
	id := n0.newTxnID(Write)
	deps := Deps{}
	for i := range 5 {
		var r preAcceptReply
		require.NoError(t, n0.send(ctx, c.ids[i], mPreAccept, &preAcceptReq{ID: id, Txn: txn}, &r))
		require.True(t, r.FastVote)
		deps = deps.with(r.Deps)
	}
	require.Len(t, deps[keyString(k3)], 2)
	// Committed (on the fast path) at n1 only, with k0's dependencies.
	var rep commitReply
	require.NoError(t, n0.send(ctx, "n1", mCommit, &commitReq{ID: id, ExecuteAt: id.Timestamp, Deps: deps.slice([]Key{k0}), Scope: []Key{k0},
		Txn: txn, Keys: txn.Keys}, &rep))
	require.Equal(t, ok, rep.Outcome)
	// k0's quorum is {n0, n1}: the recovery finds the decision there, and
	// none on k3.
	c.crash(2)
	require.NoError(t, c.node(4).recover(ctx, id, txn, txn.Keys))
	require.Eventually(t, func() bool {
		for _, i := range []int{0, 1, 3, 4} {
			if s, _ := c.status(i, id); s != Applied {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond)
	for _, i := range []int{3, 4} {
		cmd := c.command(i, id)
		require.Equal(t, id.Timestamp, cmd.ExecuteAt)
		require.Equal(t, deps[keyString(k3)], cmd.Deps[keyString(k3)], "n%d", i)
	}
	require.Equal(t, deps[keyString(k0)], c.command(1, id).Deps[keyString(k0)])
}
