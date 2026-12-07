package db

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/cluster"
)

// movementSchema is metadata with nodes n0..n<count-1> of one token each,
// 0, 100, 200..., and a keyspace ks of a replication factor.
func movementSchema(count, rf int) *Schema {
	s := &Schema{Nodes: map[string]*cluster.Node{}, Keyspaces: map[string]*Keyspace{
		"ks": {Name: "ks", Replication: map[string]string{"class": "SimpleStrategy", "replication_factor": fmt.Sprint(rf)}},
	}}
	for i := range count {
		id := fmt.Sprint("n", i)
		s.Nodes[id] = &cluster.Node{Addr: id, HostID: id, Status: cluster.StatusNormal, DataCenter: "dc1", Rack: "r1", Tokens: []int64{int64(i) * 100}}
	}
	return s
}

func withJoining(s *Schema, id string, token int64) *Schema {
	s.Nodes[id] = &cluster.Node{Addr: id, HostID: id, Status: cluster.StatusJoining, DataCenter: "dc1", Rack: "r1", Tokens: []int64{token}}
	return s
}

func withLeaving(s *Schema, id string) *Schema {
	s.Nodes[id].Status = cluster.StatusLeaving
	return s
}

// TestMovementConflicts: movements of disjoint ranges run together;
// movements moving a same range, directly or through one another, do not.
func TestMovementConflicts(t *testing.T) {
	// RF 1: a join at 50 moves (0, 50]; the leave of n3 moves (200, 300].
	s := withLeaving(withJoining(movementSchema(6, 1), "j", 50), "n3")
	require.NoError(t, movementConflict(s, "j"))
	require.NoError(t, movementConflict(s, "n3"))
	byNode, ok := movementRanges(s)
	require.True(t, ok)
	require.Equal(t, map[int64]bool{50: true}, byNode["j"]["ks"])
	require.Equal(t, map[int64]bool{300: true}, byNode["n3"]["ks"])

	// A join at 250 takes part of (200, 300] too.
	s = withLeaving(withJoining(movementSchema(6, 1), "j", 250), "n3")
	require.ErrorIs(t, movementConflict(s, "j"), errRangeMovement)
	require.ErrorIs(t, movementConflict(s, "n3"), errRangeMovement)

	// A join at 350 does not take (200, 300], but once n3 has left,
	// (200, 300] goes to the next node: the joining one.
	s = withLeaving(withJoining(movementSchema(6, 1), "j", 350), "n3")
	require.ErrorIs(t, movementConflict(s, "n3"), errRangeMovement)

	// RF 2: a join at 50 and the leave of n7, far apart.
	s = withLeaving(withJoining(movementSchema(10, 2), "j", 50), "n7")
	require.NoError(t, movementConflict(s, "n7"))
	// The leave of n1 changes the second replica of (0, 50].
	s = withLeaving(withJoining(movementSchema(10, 2), "j", 50), "n1")
	require.ErrorIs(t, movementConflict(s, "n1"), errRangeMovement)

	// A replacement moves the ranges of the node it replaces.
	s = movementSchema(10, 1)
	s.Nodes["r"] = &cluster.Node{Addr: "r", HostID: "r", Status: cluster.StatusJoining, Replaces: "n5", DataCenter: "dc1", Rack: "r1", Tokens: []int64{500}}
	byNode, _ = movementRanges(s)
	require.Equal(t, map[int64]bool{500: true}, byNode["r"]["ks"])
	require.NoError(t, movementConflict(withLeaving(s.clone(), "n6"), "n6"), "(500, 600] goes to n7 either way")
	require.ErrorIs(t, movementConflict(withLeaving(s.clone(), "n4"), "n4"), errRangeMovement, "(300, 400] goes to the node of token 500: replaced or replacing")

	// At most maxMovements at once.
	s = movementSchema(20, 1)
	for i := range maxMovements + 1 {
		withLeaving(s, fmt.Sprint("n", 2*i+1))
	}
	require.ErrorIs(t, movementConflict(s, "n1"), errRangeMovement)
}

// pickDisjointJoin returns a token for a node joining c's ring that moves
// none of the ranges the leave of node leaving moves.
func pickDisjointJoin(t *testing.T, s *Schema, leaving string) int64 {
	var all []int64
	for _, n := range s.Nodes {
		all = append(all, n.Tokens...)
	}
	slices.Sort(all)
	for _, tok := range all {
		cand := s.clone()
		withJoining(cand, "probe", tok-1)
		withLeaving(cand, leaving)
		if movementConflict(cand, leaving) == nil {
			return tok - 1
		}
	}
	t.Fatal("no token to join at without moving the leaving node's ranges")
	return 0
}

// TestClusterConcurrentMovements: a decommission runs to its end while a
// node (dead) is joining elsewhere in the ring: the movements move
// disjoint ranges, and the decommission's barriers do not wait for the
// joining node's ranges' replicas. A leave of ranges the join moves is
// refused.
func TestClusterConcurrentMovements(t *testing.T) {
	c := newTestCluster(t, 4)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(100 * time.Millisecond)
	for i := 0; i < 200; i++ {
		c.ok(i%4, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	const leaving = 3
	leavingID := c.nodes[leaving].local.HostID
	tok := pickDisjointJoin(t, c.nodes[0].schema.Load(), leavingID)
	dead := addDeadNodeTokens(t, c, cluster.StatusJoining, []int64{tok})

	// A node whose ranges the join moves cannot leave meanwhile.
	s := c.nodes[0].schema.Load()
	for i := 1; i < leaving; i++ {
		cand := withLeaving(s.clone(), c.nodes[i].local.HostID)
		if movementConflict(cand, c.nodes[i].local.HostID) != nil {
			require.ErrorIs(t, c.nodes[i].Decommission(), errRangeMovement)
			break
		}
	}

	done := make(chan error, 1)
	go func() { done <- c.nodes[leaving].Decommission() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("the decommission waited for the other movement")
	}
	s = c.nodes[0].schema.Load()
	require.Equal(t, cluster.StatusLeft, s.Nodes[leavingID].Status)
	require.Equal(t, cluster.StatusJoining, s.Nodes[dead.HostID].Status, "the join is still in progress")
	c.stop(leaving)
	c.nodes, c.addrs, c.fs = c.nodes[:leaving], c.addrs[:leaving], c.fs[:leaving]
	require.Eventually(t, func() bool { return len(c.nodes[2].proxy.ring.Load().Nodes()) == 3 }, 5*time.Second, 10*time.Millisecond)
	c.checkReplicas(200)
	require.Len(t, c.values(0, one, "SELECT k FROM ks.kv"), 200)

	require.NoError(t, c.nodes[0].CancelMovement(dead.HostID))
}

// addDeadNodeTokens is addDeadNode with the node's tokens.
func addDeadNodeTokens(t *testing.T, c *testCluster, status string, tokens []int64) *cluster.Node {
	n := &cluster.Node{Addr: freeAddr(t), HostID: fmt.Sprintf("dead-%d", time.Now().UnixNano()), DataCenter: "datacenter1", Rack: "rack1",
		Tokens: tokens, Status: status, ReleaseVersion: ReleaseVersion}
	_, err := c.nodes[0].change("REGISTER", func(next *Schema) (message.Message, bool, error) {
		m := *n
		m.Ordinal = cluster.NextOrdinal(next.Nodes)
		next.Nodes[m.HostID] = &m
		next.logDetail = fmt.Sprintf("%s %s as %s", m.HostID, m.Addr, m.Status)
		return nil, true, nil
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		for _, d := range c.nodes {
			if d != nil && d.schema.Load().Nodes[n.HostID] == nil {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond)
	return n
}

// TestClusterCancelLeave: a leave is cancelled from LEAVING in one commit
// and from MID_LEAVE back through LEAVING; the node is a replica again,
// with every write, steps of the cancelled leave fail, and a decommission
// started again streams everything again (writes after the cancel
// reached only the old owners).
func TestClusterCancelLeave(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(100 * time.Millisecond)
	write := func(from, to int) {
		for i := from; i < to; i++ {
			c.ok(i%3, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
		}
	}
	write(0, 100)
	const leaving = 2
	p := c.nodes[leaving].proxy
	id := c.nodes[leaving].local.HostID
	status := func() string { return c.nodes[0].schema.Load().Nodes[id].Status }

	// From LEAVING.
	require.NoError(t, p.startMovement("PREPARE_LEAVE", id, cluster.StatusLeaving))
	require.ErrorContains(t, c.nodes[0].CancelMovement(c.addrs[0]), "no movement to cancel")
	require.NoError(t, c.nodes[0].CancelMovement(c.addrs[leaving]))
	require.Equal(t, cluster.StatusNormal, status())
	require.ErrorIs(t, p.setStatus("MID_LEAVE", cluster.StatusMidLeave), errMovementChanged, "a step of the cancelled leave")

	// From MID_LEAVE (streamed, reads moved to the new owners), by the
	// leaving node itself.
	require.NoError(t, p.unbootstrap())
	require.Equal(t, cluster.StatusMidLeave, status())
	write(100, 150)
	require.NoError(t, c.nodes[leaving].CancelMovement(c.addrs[leaving]))
	require.Equal(t, cluster.StatusNormal, status())
	kinds := logKinds(c.nodes[0], id)
	require.Equal(t, []string{"PREPARE_LEAVE", "CANCEL_LEAVE", "PREPARE_LEAVE", "MID_LEAVE", "CANCEL_MID_LEAVE", "CANCEL_LEAVE"}, kinds[len(kinds)-6:])
	require.ErrorIs(t, p.setStatus("FINISH_LEAVE", cluster.StatusLeft), errMovementChanged)
	require.Eventually(t, func() bool { return len(c.nodes[1].proxy.ring.Load().Nodes()) == 3 }, 5*time.Second, 10*time.Millisecond)
	c.checkReplicas(150)

	// Writes now reach only the old owners; a new decommission streams
	// them too.
	write(150, 250)
	require.NoError(t, c.nodes[leaving].Decommission())
	require.Equal(t, cluster.StatusLeft, status())
	c.stop(leaving)
	c.nodes, c.addrs, c.fs = c.nodes[:leaving], c.addrs[:leaving], c.fs[:leaving]
	require.Eventually(t, func() bool { return len(c.nodes[1].proxy.ring.Load().Nodes()) == 2 }, 5*time.Second, 10*time.Millisecond)
	c.checkReplicas(250)
}
