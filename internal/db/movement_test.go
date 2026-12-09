package db

import (
	"fmt"
	"math/rand/v2"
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
	byNode := movementRanges(s)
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
	byNode = movementRanges(s)
	require.Equal(t, map[int64]bool{500: true}, byNode["r"]["ks"])
	require.NoError(t, movementConflict(withLeaving(s.clone(), "n6"), "n6"), "(500, 600] goes to n7 either way")
	require.ErrorIs(t, movementConflict(withLeaving(s.clone(), "n4"), "n4"), errRangeMovement, "(300, 400] goes to the node of token 500: replaced or replacing")

	// Any number of disjoint movements at once.
	s = movementSchema(40, 1)
	for i := range 12 {
		withLeaving(s, fmt.Sprint("n", 3*i+1))
		withJoining(s, fmt.Sprint("j", i), int64(3*i+2)*100+50)
	}
	for id := range movementRanges(s) {
		require.NoError(t, movementConflict(s, id), id)
	}
}

// TestMovementRangesCoverEveryStep checks movementRanges against every
// combination of the movements' steps, on random rings: a range is among
// a movement's exactly when one of its steps changes the range's replicas
// (the other movements at any step).
func TestMovementRangesCoverEveryStep(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	for iter := 0; iter < 1000; iter++ {
		checkMovementRanges(t, iter, randomMovements(rnd, 4+rnd.IntN(6), 1+rnd.IntN(6)))
	}
}

// TestMovementRangesManyMovements is TestMovementRangesCoverEveryStep
// with 7 to 10 movements at once, crowding the walks.
func TestMovementRangesManyMovements(t *testing.T) {
	rnd := rand.New(rand.NewPCG(5, 6))
	for iter := 0; iter < 40; iter++ {
		checkMovementRanges(t, iter, randomMovements(rnd, 8+rnd.IntN(5), 7+rnd.IntN(4)))
	}
}

// randomMovements returns metadata with count nodes, in two data centers
// and several racks, and up to moves movements: joins (some replacing,
// on the same rack or another), leaves.
func randomMovements(rnd *rand.Rand, count, moves int) *Schema {
	repls := []map[string]string{
		{"class": "SimpleStrategy", "replication_factor": "1"},
		{"class": "SimpleStrategy", "replication_factor": "2"},
		{"class": "SimpleStrategy", "replication_factor": "3"},
		{"class": "NetworkTopologyStrategy", "dc1": "2", "dc2": "1"},
		{"class": "NetworkTopologyStrategy", "dc1": "3"},
	}
	s := &Schema{Nodes: map[string]*cluster.Node{}, Keyspaces: map[string]*Keyspace{}}
	for i, r := range repls {
		name := fmt.Sprint("ks", i)
		s.Keyspaces[name] = &Keyspace{Name: name, Replication: r}
	}
	used := map[int64]bool{}
	token := func() int64 {
		for {
			t := rnd.Int64N(1000)
			if !used[t] {
				used[t] = true
				return t
			}
		}
	}
	for i := range count {
		id := fmt.Sprint("n", i)
		n := &cluster.Node{Addr: id, HostID: id, Status: cluster.StatusNormal,
			DataCenter: fmt.Sprint("dc", 1+rnd.IntN(2)), Rack: fmt.Sprint("r", rnd.IntN(3))}
		for range 1 + rnd.IntN(3) {
			n.Tokens = append(n.Tokens, token())
		}
		slices.Sort(n.Tokens)
		s.Nodes[id] = n
	}
	for m := range moves {
		switch rnd.IntN(3) {
		case 0:
			id := fmt.Sprint("j", m)
			n := &cluster.Node{Addr: id, HostID: id, Status: cluster.StatusJoining,
				DataCenter: fmt.Sprint("dc", 1+rnd.IntN(2)), Rack: fmt.Sprint("r", rnd.IntN(4)), Tokens: []int64{token()}}
			s.Nodes[id] = n
		case 1:
			id := fmt.Sprint("n", rnd.IntN(count))
			// Not one being replaced: the replacement owns its tokens.
			if s.Nodes[id].Status == cluster.StatusNormal && !slices.ContainsFunc(nodeList(s), func(n cluster.Node) bool { return n.Replaces == id }) {
				s.Nodes[id].Status = cluster.StatusLeaving
			}
		case 2:
			r := s.Nodes[fmt.Sprint("n", rnd.IntN(count))]
			if r.Status != cluster.StatusNormal || slices.ContainsFunc(nodeList(s), func(n cluster.Node) bool { return n.Replaces == r.HostID }) {
				continue
			}
			id := fmt.Sprint("x", m)
			rack := r.Rack
			if rnd.IntN(2) == 0 {
				rack = "r9"
			}
			// Half reuse the dead node's address (a pod keeping its name).
			addr := id
			if rnd.IntN(2) == 0 {
				addr = r.Addr
			}
			s.Nodes[id] = &cluster.Node{Addr: addr, HostID: id, Status: cluster.StatusJoining, Replaces: r.HostID,
				DataCenter: r.DataCenter, Rack: rack, Tokens: slices.Clone(r.Tokens)}
		}
	}
	return s
}

// checkMovementRanges checks movementRanges against every combination of
// the movements' steps, both ways.
func checkMovementRanges(t *testing.T, iter int, s *Schema) {
	t.Helper()
	got := movementRanges(s)
	want := bruteForceMovementRanges(s)
	for id, ks := range want {
		for name, toks := range ks {
			for tok := range toks {
				require.True(t, got[id][name][tok], "iteration %d: %s moves the range ending at %d of %s (%v)", iter, id, tok, name, s.Keyspaces[name].Replication)
			}
		}
	}
	// And no more: a range is locked only if the movement does change its
	// replicas at some step.
	for id, ks := range got {
		for name, toks := range ks {
			for tok := range toks {
				require.True(t, want[id][name][tok], "iteration %d: %s does not move the range ending at %d of %s (%v)", iter, id, tok, name, s.Keyspaces[name].Replication)
			}
		}
	}
	// Focused on one movement: its ranges, and the others' where they
	// meet them.
	flat := func(m map[string]map[int64]bool) map[string]bool {
		out := map[string]bool{}
		for name, toks := range m {
			for tok := range toks {
				out[fmt.Sprint(name, "/", tok)] = true
			}
		}
		return out
	}
	for focus := range got {
		focused := movementRangesOf(s, focus, true, "")
		require.Equal(t, map[string]map[int64]bool(focused[focus]), movementRangesOf(s, focus, false, "")[focus], "iteration %d: only %s", iter, focus)
		mine := flat(got[focus])
		require.Equal(t, mine, flat(focused[focus]), "iteration %d: focused on %s", iter, focus)
		for id := range got {
			if id == focus {
				continue
			}
			shared := map[string]bool{}
			for r := range flat(got[id]) {
				if mine[r] {
					shared[r] = true
				}
			}
			require.Equal(t, shared, flat(focused[id]), "iteration %d: %s focused on %s", iter, id, focus)
		}
	}
}

// bruteForceMovementRanges is movementRanges by placing every combination
// of the movements' steps.
func bruteForceMovementRanges(s *Schema) map[string]map[string]map[int64]bool {
	var moving []*cluster.Node
	replaced := map[string]bool{}
	for _, n := range s.Nodes {
		if cluster.Moving(n.Status) {
			moving = append(moving, n)
			if n.Replaces != "" {
				replaced[n.Replaces] = true
			}
		}
	}
	normal := func(m *cluster.Node) cluster.Node {
		c := *m
		c.Status = cluster.StatusNormal
		return c
	}
	var base []cluster.Node
	var tokens []int64
	for _, n := range s.Nodes {
		tokens = append(tokens, n.Tokens...)
		if n.Status == cluster.StatusNormal && !replaced[n.HostID] {
			base = append(base, *n)
		}
	}
	slices.Sort(tokens)
	tokens = slices.Compact(tokens)
	states := make([][2][]cluster.Node, len(moving))
	for i, n := range moving {
		switch n.Status {
		case cluster.StatusJoining, cluster.StatusMidJoin:
			if r := s.Nodes[n.Replaces]; r != nil {
				states[i][0] = []cluster.Node{normal(r)}
			}
			states[i][1] = []cluster.Node{normal(n)}
		default:
			states[i][0] = []cluster.Node{normal(n)}
		}
	}
	rings := make([]*cluster.Ring, 1<<len(moving))
	for combo := range rings {
		nodes := slices.Clone(base)
		for i := range moving {
			nodes = append(nodes, states[i][combo>>i&1]...)
		}
		rings[combo] = cluster.NewRing(nodes)
	}
	hosts := func(ns []*cluster.Node) string {
		var ids []string
		for _, n := range ns {
			ids = append(ids, n.HostID)
		}
		slices.Sort(ids)
		return fmt.Sprint(ids)
	}
	out := map[string]map[string]map[int64]bool{}
	for name, k := range s.Keyspaces {
		for _, tok := range tokens {
			for i, n := range moving {
				for combo := range rings {
					if combo>>i&1 == 0 && hosts(rings[combo].Replicas(k.Replication, tok)) != hosts(rings[combo|1<<i].Replicas(k.Replication, tok)) {
						if out[n.HostID] == nil {
							out[n.HostID] = map[string]map[int64]bool{}
						}
						if out[n.HostID][name] == nil {
							out[n.HostID][name] = map[int64]bool{}
						}
						out[n.HostID][name][tok] = true
						break
					}
				}
			}
		}
	}
	return out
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

// TestMovementNTSRackSkipNoConflict checks that a movement that only adds
// a node the rack rule skips locks nothing: n0 leaves, and a node joins
// at 150 on r1, right after n1 on r1. The ranges n0's leave moves reach
// n1 and n2 (r1, r2) before 150 matters: the joiner is skipped, its rack
// being used, so the two run together. The walk bound alone (n1, then
// 150, then n2) took them to conflict.
func TestMovementNTSRackSkipNoConflict(t *testing.T) {
	build := func(joinAt int64, rack string) *Schema {
		s := &Schema{Nodes: map[string]*cluster.Node{}, Keyspaces: map[string]*Keyspace{
			"ks": {Name: "ks", Replication: map[string]string{"class": "NetworkTopologyStrategy", "dc1": "2"}}}}
		for i, r := range []string{"r0", "r1", "r2", "r0", "r1", "r2"} {
			id := fmt.Sprint("n", i)
			s.Nodes[id] = &cluster.Node{Addr: id, HostID: id, Status: cluster.StatusNormal, DataCenter: "dc1", Rack: r, Tokens: []int64{int64(i * 100)}}
		}
		s.Nodes["n0"].Status = cluster.StatusLeaving
		s.Nodes["j"] = &cluster.Node{Addr: "j", HostID: "j", Status: cluster.StatusJoining, DataCenter: "dc1", Rack: rack, Tokens: []int64{joinAt}}
		return s
	}
	require.NoError(t, movementConflict(build(150, "r1"), "j"))
	// At 50 the joiner is the first replica of n0's next range: a real
	// conflict.
	require.ErrorIs(t, movementConflict(build(50, "r1"), "j"), errRangeMovement)

	// Without the exact search, the bound alone conflicts.
	defer func(b int) { movementSearchBudget = b }(movementSearchBudget)
	movementSearchBudget = 0
	require.ErrorIs(t, movementConflict(build(150, "r1"), "j"), errRangeMovement)
}

// TestReplicationChangeDuringMovement refuses to change a keyspace's
// replication while a movement moves its ranges, under the old
// replication or the new one, and allows it for keyspaces the movements
// do not touch.
func TestReplicationChangeDuringMovement(t *testing.T) {
	ntsIn := func(s *Schema, name string, repl map[string]string) *Schema {
		s.Keyspaces[name] = &Keyspace{Name: name, Replication: repl}
		return s
	}
	alter := func(s *Schema, name string, repl map[string]string) error {
		if err := replicationChangeConflict(s, name); err != nil {
			return err
		}
		next := s.clone()
		k := *next.Keyspaces[name]
		k.Replication = repl
		next.Keyspaces[name] = &k
		return replicationChangeConflict(next, name)
	}
	rf := func(n int) map[string]string {
		return map[string]string{"class": "SimpleStrategy", "replication_factor": fmt.Sprint(n)}
	}
	// A join at 50 moves ks's (0, 50] at RF 1.
	s := withJoining(movementSchema(6, 1), "j", 50)
	err := alter(s, "ks", rf(2))
	require.Error(t, err)
	require.Contains(t, err.Error(), "Cannot alter the replication of keyspace ks while node j")

	// A keyspace replicated only to a data center without the movement,
	// before and after, is not held up.
	s = ntsIn(s, "other", map[string]string{"class": "NetworkTopologyStrategy", "dc2": "1"})
	require.NoError(t, alter(s, "other", map[string]string{"class": "NetworkTopologyStrategy", "dc2": "3"}))
	// Moved into the data center of the movement: refused, by the new
	// replication.
	require.Error(t, alter(s, "other", map[string]string{"class": "NetworkTopologyStrategy", "dc1": "1"}))
	// No movement: allowed.
	require.NoError(t, alter(movementSchema(6, 1), "ks", rf(3)))
}

// TestClusterReplicationChangeDuringLeave runs the check through CQL: an
// ALTER KEYSPACE of the replication fails while a node is leaving, and
// succeeds once the leave is cancelled.
func TestClusterReplicationChangeDuringLeave(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	time.Sleep(100 * time.Millisecond)
	const leaving = 2
	id := c.nodes[leaving].local.HostID
	require.NoError(t, c.nodes[leaving].proxy.startMovement("PREPARE_LEAVE", id, cluster.StatusLeaving))

	res := c.exec(0, quorum, "ALTER KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	e, ok := res.(message.Error)
	require.True(t, ok, "%T", res)
	require.Contains(t, e.GetErrorMessage(), "Cannot alter the replication of keyspace ks")
	// Other properties still change.
	c.ok(0, quorum, "ALTER KEYSPACE ks WITH durable_writes = false")
	// A keyspace the leave would leave short of replicas is not created;
	// one it can serve is.
	res = c.exec(0, quorum, "CREATE KEYSPACE big WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	e, ok = res.(message.Error)
	require.True(t, ok, "%T", res)
	require.Contains(t, e.GetErrorMessage(), "Cannot create keyspace big with replication factor 3 while nodes are leaving")
	c.ok(0, quorum, "CREATE KEYSPACE small WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")

	require.NoError(t, c.nodes[0].CancelMovement(c.addrs[leaving]))
	c.ok(0, quorum, "ALTER KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	require.Equal(t, "3", c.nodes[1].schema.Load().Keyspaces["ks"].Replication["replication_factor"])
}

// TestClusterReplicationChangeOffMovingDC moves a keyspace, through CQL,
// off the data center where a node is leaving: the new replication
// touches no movement, the old one does, so it is refused too.
func TestClusterReplicationChangeOffMovingDC(t *testing.T) {
	c := newTestCluster(t, 4, "dc1", "dc1", "dc1", "dc2")
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2}")
	time.Sleep(100 * time.Millisecond)
	const leaving = 2
	require.NoError(t, c.nodes[leaving].proxy.startMovement("PREPARE_LEAVE", c.nodes[leaving].local.HostID, cluster.StatusLeaving))

	res := c.exec(0, quorum, "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc2': 1}")
	e, ok := res.(message.Error)
	require.True(t, ok, "%T: the old replication moves with the leave", res)
	require.Contains(t, e.GetErrorMessage(), "Cannot alter the replication of keyspace ks")

	require.NoError(t, c.nodes[0].CancelMovement(c.addrs[leaving]))
	c.ok(0, quorum, "ALTER KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc2': 1}")
}

// TestCreateKeyspaceDuringMovements refuses a keyspace under which
// movements in progress would share ranges, or that leaves in progress
// would leave short of replicas, and creates the others.
func TestCreateKeyspaceDuringMovements(t *testing.T) {
	create := func(s *Schema, name string, rf int) error {
		s = s.clone()
		s.Keyspaces[name] = &Keyspace{Name: name, Replication: map[string]string{"class": "SimpleStrategy", "replication_factor": fmt.Sprint(rf)}}
		return createKeyspaceConflict(s, name)
	}
	// RF 1: the join at 50 and the leave of n3 move disjoint ranges.
	s := withLeaving(withJoining(movementSchema(6, 1), "j", 50), "n3")
	require.NoError(t, movementConflict(s, "j"))
	require.NoError(t, create(s, "one", 1))
	// RF 3: both move the range ending at 50.
	err := create(s, "three", 3)
	require.Error(t, err)
	require.Contains(t, err.Error(), "are moving ranges it would share")

	// A leave of 3 nodes: RF 3 would be short; RF 2 fits; RF 5 never fit.
	s = withLeaving(movementSchema(3, 1), "n2")
	require.ErrorContains(t, create(s, "three", 3), "while nodes are leaving: 2 would remain")
	require.NoError(t, create(s, "two", 2))
	require.NoError(t, create(s, "five", 5))
	// Still once the leave is MID_LEAVE (no longer read from, not done).
	s.Nodes["n2"].Status = cluster.StatusMidLeave
	require.ErrorContains(t, create(s, "three", 3), "while nodes are leaving: 2 would remain")
	require.NoError(t, create(s, "two", 2))
}

// TestFindNodeSameAddress: a replacement may reuse the address of the
// node it replaces; an address then names the one an operation is for,
// a host id names either.
func TestFindNodeSameAddress(t *testing.T) {
	s := movementSchema(3, 1)
	s.Nodes["n1"].Addr = "a"
	s.Nodes["r"] = &cluster.Node{Addr: "a", HostID: "r", Replaces: "n1", Status: cluster.StatusJoining, DataCenter: "dc1", Rack: "r1", Tokens: []int64{100}}
	moving := func(n *cluster.Node) bool { return cluster.Moving(n.Status) }
	notJoining := func(n *cluster.Node) bool { return n.Status != cluster.StatusJoining }
	for range 20 { // map order
		n, err := findNode(s, "a", moving)
		require.NoError(t, err)
		require.Equal(t, "r", n.HostID)
		n, err = findNode(s, "a", notJoining)
		require.NoError(t, err)
		require.Equal(t, "n1", n.HostID)
	}
	n, err := findNode(s, "n1", moving)
	require.NoError(t, err)
	require.Equal(t, "n1", n.HostID)
	_, err = findNode(s, "a", func(*cluster.Node) bool { return true })
	require.ErrorContains(t, err, "several nodes have address a")
	_, err = findNode(s, "zz", moving)
	require.ErrorContains(t, err, "no node zz")
	s.Nodes["n1"].Status = cluster.StatusLeft
	n, err = findNode(s, "a", notJoining)
	require.NoError(t, err)
	require.Equal(t, "r", n.HostID, "a LEFT node is not named")
}
