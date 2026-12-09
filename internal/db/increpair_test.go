package db

import (
	"fmt"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// writeOnly writes a row to one node's engine alone, so replicas diverge.
func (c *testCluster) writeOnly(n int, q string) {
	c.t.Helper()
	pr := mustPrepare(c.t, c.nodes[n], q)
	e := &execCtx{d: c.nodes[n], now: time.Now(), cl: one}
	e.nowSec = e.now.Unix()
	mu := &mutation{}
	require.NoError(c.t, pr.state.Load().stmt.(*modification).addMutations(e, mu))
	require.NoError(c.t, c.nodes[n].applyLocal(mu.writes))
}

// localValue reads a row on one node alone ("" if it has none).
func (c *testCluster) localValue(n int, q string) string {
	c.t.Helper()
	res := c.nodes[n].Execute(mustPrepare(c.t, c.nodes[n], q), &RequestOptions{Consistency: one, local: true})
	rows := res.(*message.RowsResult).Data
	if len(rows) == 0 {
		return ""
	}
	return string(rows[0][0])
}

func kvStatus(t *testing.T, d *DB) RepairStatus {
	t.Helper()
	for _, s := range d.RepairStatus("ks") {
		if s.Table == "kv" {
			return s
		}
	}
	t.Fatal("no status of ks.kv")
	return RepairStatus{}
}

// TestClusterIncrementalRepair repairs diverged replicas incrementally:
// the first session validates everything, the next only what was written
// since; every replica ends with the same, repaired, data.
func TestClusterIncrementalRepair(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'only_purge_repaired_tombstones': 'true'}")
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 200; i++ {
		c.ok(i%3, all, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	for i := 0; i < 10; i++ {
		c.writeOnly(1, fmt.Sprintf("UPDATE ks.kv SET v = 'one%d' WHERE k = %d", i, i))
		c.writeOnly(2, fmt.Sprintf("UPDATE ks.kv SET v = 'two%d' WHERE k = %d", i+100, i+100))
	}
	check := func(want map[int]string) {
		t.Helper()
		for k, v := range want {
			for n := range c.nodes {
				require.Equal(t, v, c.localValue(n, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", k)), "node %d key %d", n, k)
			}
		}
	}

	st, err := c.nodes[0].RepairIncremental("ks")
	require.NoError(t, err)
	require.NotEmpty(t, st.Session)
	require.Positive(t, st.Mismatches)
	require.Positive(t, st.Streamed)
	first := st.Validated
	want := map[int]string{}
	for i := 0; i < 10; i++ {
		want[i], want[i+100] = fmt.Sprint("one", i), fmt.Sprint("two", i+100)
	}
	check(want)
	for n, d := range c.nodes {
		s := kvStatus(t, d)
		require.Zero(t, s.PendingBytes, "node %d", n)
		require.Zero(t, s.UnrepairedBytes, "node %d", n)
		require.Equal(t, 100.0, s.PercentRepaired, "node %d", n)
		require.Positive(t, s.OldestRepairedAt)
	}

	// Nothing new: nothing to validate.
	st, err = c.nodes[1].RepairIncremental("ks")
	require.NoError(t, err)
	require.Zero(t, st.Validated)
	require.Zero(t, st.Mismatches)

	// New writes, one of them on one replica only: the next session
	// validates only them.
	for i := 300; i < 305; i++ {
		c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	c.writeOnly(2, "UPDATE ks.kv SET v = 'late' WHERE k = 7")
	st, err = c.nodes[0].RepairIncremental("ks")
	require.NoError(t, err)
	require.Positive(t, st.Validated)
	require.Less(t, st.Validated, first/4, "only the new data is validated")
	require.Positive(t, st.Mismatches)
	want[7] = "late"
	want[302] = "v302"
	check(want)
	for n, d := range c.nodes {
		require.Equal(t, 100.0, kvStatus(t, d).PercentRepaired, "node %d", n)
	}

	// A range of one table, incrementally.
	c.writeOnly(1, "UPDATE ks.kv SET v = 'ranged' WHERE k = 3")
	st, err = c.nodes[2].RepairRangeIncremental("ks", "kv", -1<<63, 1<<63-1)
	require.NoError(t, err)
	require.Positive(t, st.Mismatches)
	want[3] = "ranged"
	check(want)
}

// TestClusterIncrementalRepairFailure checks that a session needs every
// replica, that a failed session gives its data back to the unrepaired
// set, and that a replica releases the sessions it held when it restarts.
func TestClusterIncrementalRepairFailure(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 50; i++ {
		c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	storage := c.nodes[0].schema.Load().Keyspaces["ks"].Tables["kv"].Storage

	// A session prepared on node 2, whose coordinator is lost.
	p2 := c.nodes[2].proxy
	_, err := p2.repairStep(c.addrs[2], treeRequest{Op: "prepare", Session: "00aa", Tables: []repairTableSpec{{Table: uint64(storage), Ranges: tokenRangesOf(-1<<63, 1<<63-1)}}})
	require.NoError(t, err)
	require.Positive(t, kvStatus(t, c.nodes[2]).PendingBytes)
	// Stale sessions of other nodes are refused.
	_, err = p2.localTree("00bb", storage, tokenRangesOf(-1<<63, 1<<63-1)[0])
	require.ErrorIs(t, err, errUnknownRepairSession)
	// A failed session gives the data back.
	_, err = c.nodes[0].proxy.repairStep(c.addrs[2], treeRequest{Op: "fail", Session: "00aa"})
	require.NoError(t, err)
	s := kvStatus(t, c.nodes[2])
	require.Zero(t, s.PendingBytes)
	require.Positive(t, s.UnrepairedBytes)

	_, err = p2.repairStep(c.addrs[2], treeRequest{Op: "prepare", Session: "00cc", Tables: []repairTableSpec{{Table: uint64(storage), Ranges: tokenRangesOf(-1<<63, 1<<63-1)}}})
	require.NoError(t, err)
	c.stop(2)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[2]) }, 10*time.Second, 20*time.Millisecond)
	_, err = c.nodes[0].RepairIncremental("ks")
	require.ErrorContains(t, err, "needs every replica up")
	// A full repair still runs, with the replicas that are up.
	_, err = c.nodes[0].Repair("ks")
	require.NoError(t, err)

	c.start(2)
	c.waitConverged()
	s = kvStatus(t, c.nodes[2])
	require.Zero(t, s.PendingBytes, "released at startup")
	require.Positive(t, s.UnrepairedBytes)
	st, err := c.nodes[0].RepairIncremental("ks")
	require.NoError(t, err)
	require.Positive(t, st.Validated)
	for n := range c.nodes {
		require.Equal(t, 100.0, kvStatus(t, c.nodes[n]).PercentRepaired, "node %d", n)
	}
}

// TestClusterIncrementalRepairForce repairs with a replica down: the live
// replicas synchronize, but the data is not marked repaired.
func TestClusterIncrementalRepairForce(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 50; i++ {
		c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	c.writeOnly(1, "UPDATE ks.kv SET v = 'one' WHERE k = 1")
	c.stop(2)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[2]) }, 10*time.Second, 20*time.Millisecond)

	_, err := c.nodes[0].RepairIncremental("ks")
	require.ErrorContains(t, err, "needs every replica up")
	st, err := c.nodes[0].RepairIncrementalWith(RepairOptions{Keyspace: "ks", Force: true})
	require.NoError(t, err)
	require.Equal(t, []string{c.addrs[2]}, st.Skipped)
	require.False(t, st.Repaired)
	require.Positive(t, st.Mismatches)
	for _, n := range []int{0, 1} {
		require.Equal(t, "one", c.localValue(n, "SELECT v FROM ks.kv WHERE k = 1"), "node %d", n)
		s := kvStatus(t, c.nodes[n])
		require.Zero(t, s.PendingBytes, "node %d", n)
		require.Zero(t, s.RepairedBytes, "node %d: not promoted", n)
	}
}

// TestClusterRepairPreview compares replicas without streaming: their
// unrepaired data, their repaired data, or all of it.
func TestClusterRepairPreview(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 50; i++ {
		c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	c.writeOnly(1, "UPDATE ks.kv SET v = 'one' WHERE k = 1")
	preview := func(kind string) RepairStats {
		t.Helper()
		st, err := c.nodes[0].RepairIncrementalWith(RepairOptions{Keyspace: "ks", Preview: kind})
		require.NoError(t, err)
		require.Equal(t, kind, st.Preview)
		require.Zero(t, st.Streamed)
		require.Empty(t, st.Session)
		return st
	}
	require.Positive(t, preview(PreviewUnrepaired).Mismatches)
	require.Positive(t, preview(PreviewAll).Mismatches)
	require.Zero(t, preview(PreviewRepaired).Mismatches)
	require.Equal(t, "v1", c.localValue(0, "SELECT v FROM ks.kv WHERE k = 1"), "a preview streams nothing")

	_, err := c.nodes[0].RepairIncremental("ks")
	require.NoError(t, err)
	require.Zero(t, preview(PreviewUnrepaired).Mismatches)
	require.Zero(t, preview(PreviewRepaired).Mismatches)
	require.Zero(t, preview(PreviewAll).Mismatches)

	// Repaired data only one replica has: the repaired sets disagree.
	c.writeOnly(2, "UPDATE ks.kv SET v = 'two' WHERE k = 2")
	lt, err := c.nodes[2].engine.Table(c.nodes[2].schema.Load().Keyspaces["ks"].Tables["kv"].Storage)
	require.NoError(t, err)
	_, err = lt.PrepareRepair("0abc", []lsm.TokenRange{lsm.FullRing})
	require.NoError(t, err)
	_, err = lt.FinishRepair("0abc", time.Now().Unix())
	require.NoError(t, err)
	before := repairedMismatches(c.nodes[0])
	require.Positive(t, preview(PreviewRepaired).Mismatches)
	require.Zero(t, preview(PreviewUnrepaired).Mismatches)
	require.Greater(t, repairedMismatches(c.nodes[0]), before)

	_, err = c.nodes[0].RepairIncrementalWith(RepairOptions{Keyspace: "ks", Preview: "bogus"})
	require.Error(t, err)
}

// TestClusterIncrementalRepairSessionsSurvive loses the coordinator of
// sessions at each step: the participants persist their sessions across
// restarts and settle them from each other's states.
func TestClusterIncrementalRepairSessionsSurvive(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 50; i++ {
		c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	storage := c.nodes[0].schema.Load().Keyspaces["ks"].Tables["kv"].Storage
	// Sessions run by hand from node 0, which then "dies": nodes 1 and 2
	// take part.
	parts := []string{c.addrs[1], c.addrs[2]}
	step := func(n int, r treeRequest) error {
		t.Helper()
		r.Session = "5e55"
		if r.Op == "prepare" {
			r.Coordinator, r.Participants = c.addrs[0], parts
			r.Tables = []repairTableSpec{{Table: uint64(storage), Ranges: tokenRangesOf(-1<<63, 1<<63-1)}}
		}
		_, err := c.nodes[0].proxy.repairStep(c.addrs[n], r)
		return err
	}
	resolve := func(n int) { c.nodes[n].proxy.resolveRepairs(time.Now().Add(2 * repairSessionIdle)) }
	state := func(n int) string {
		res, err := c.nodes[0].proxy.repairStep(c.addrs[n], treeRequest{Op: "status", Session: "5e55"})
		require.NoError(t, err)
		return res.State
	}
	at := time.Now().Unix()
	for _, n := range []int{1, 2} {
		require.NoError(t, step(n, treeRequest{Op: "prepare"}))
		require.NoError(t, step(n, treeRequest{Op: "promise", RepairedAt: at}))
	}
	require.NoError(t, step(1, treeRequest{Op: "finalize", RepairedAt: at}))
	require.Error(t, step(1, treeRequest{Op: "finalize"}), "a finalize needs a time")

	// Node 2 restarts promised: it keeps its pending set, then finalizes
	// as node 1 did.
	c.stop(2)
	c.start(2)
	c.waitConverged()
	require.Positive(t, kvStatus(t, c.nodes[2]).PendingBytes, "a promised session survives a restart")
	require.Equal(t, sessionPromised, state(2))
	resolve(2)
	require.Equal(t, sessionFinalized, state(2))
	s := kvStatus(t, c.nodes[2])
	require.Zero(t, s.PendingBytes)
	require.Equal(t, 100.0, s.PercentRepaired)
	require.Equal(t, at, s.OldestRepairedAt)

	// All promised, none finalized: the janitors finalize.
	c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (100, 'x')")
	for _, n := range []int{1, 2} {
		require.NoError(t, c.nodes[0].proxy.repairStepAs(c.addrs[n], "5e56", parts, at+1))
	}
	resolve(1)
	require.Equal(t, sessionFinalized, stateOf(t, c, 1, "5e56"))
	require.Equal(t, sessionPromised, stateOf(t, c, 2, "5e56"))
	resolve(2)
	require.Equal(t, sessionFinalized, stateOf(t, c, 2, "5e56"))

	// Prepared only, coordinator gone: failed, and a failed peer fails a
	// promised one.
	c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (101, 'x')")
	for _, n := range []int{1, 2} {
		_, err := c.nodes[0].proxy.repairStep(c.addrs[n], treeRequest{Op: "prepare", Session: "5e57", Coordinator: c.addrs[0], Participants: parts,
			Tables: []repairTableSpec{{Table: uint64(storage), Ranges: tokenRangesOf(-1<<63, 1<<63-1)}}})
		require.NoError(t, err)
	}
	_, err := c.nodes[0].proxy.repairStep(c.addrs[1], treeRequest{Op: "promise", Session: "5e57", RepairedAt: at + 2})
	require.NoError(t, err)
	resolve(1)
	require.Equal(t, sessionPromised, stateOf(t, c, 1, "5e57"), "waits for the prepared peer")
	resolve(2)
	require.Equal(t, sessionFailed, stateOf(t, c, 2, "5e57"), "idle")
	resolve(1)
	require.Equal(t, sessionFailed, stateOf(t, c, 1, "5e57"))
	for _, n := range []int{1, 2} {
		s := kvStatus(t, c.nodes[n])
		require.Zero(t, s.PendingBytes, "node %d", n)
		require.Positive(t, s.UnrepairedBytes, "node %d", n)
	}
	// A failed session cannot be finalized.
	_, err = c.nodes[0].proxy.repairStep(c.addrs[1], treeRequest{Op: "finalize", Session: "5e57", RepairedAt: at})
	require.ErrorContains(t, err, "unknown incremental repair session")

	// Node 1 finalizes, then loses its record (its disk): node 2, still
	// promised, finalizes rather than fail, so both have it repaired.
	c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (102, 'x')")
	for _, n := range []int{1, 2} {
		require.NoError(t, c.nodes[0].proxy.repairStepAs(c.addrs[n], "5e58", parts, at+3))
	}
	_, err = c.nodes[0].proxy.repairStep(c.addrs[1], treeRequest{Op: "finalize", Session: "5e58", RepairedAt: at + 3})
	require.NoError(t, err)
	p1 := c.nodes[1].proxy
	p1.repairMu.Lock()
	delete(p1.repairSessions, "5e58")
	require.NoError(t, p1.saveRepairSessionsLocked())
	p1.repairMu.Unlock()
	require.Equal(t, "", stateOf(t, c, 1, "5e58"))
	resolve(2)
	require.Equal(t, sessionFinalized, stateOf(t, c, 2, "5e58"))
	for _, n := range []int{1, 2} {
		s := kvStatus(t, c.nodes[n])
		require.Zero(t, s.PendingBytes, "node %d", n)
		require.Zero(t, s.UnrepairedBytes, "node %d", n)
	}
}

// repairStepAs prepares and promises a session on a node.
func (p *proxy) repairStepAs(addr, session string, parts []string, at int64) error {
	var specs []repairTableSpec
	for _, t := range p.d.userTables() {
		specs = append(specs, repairTableSpec{Table: uint64(t.Storage), Ranges: tokenRangesOf(-1<<63, 1<<63-1)})
	}
	if _, err := p.repairStep(addr, treeRequest{Op: "prepare", Session: session, Coordinator: p.self, Participants: parts, Tables: specs}); err != nil {
		return err
	}
	_, err := p.repairStep(addr, treeRequest{Op: "promise", Session: session, RepairedAt: at})
	return err
}

func stateOf(t *testing.T, c *testCluster, n int, session string) string {
	t.Helper()
	res, err := c.nodes[0].proxy.repairStep(c.addrs[n], treeRequest{Op: "status", Session: session})
	require.NoError(t, err)
	return res.State
}

func repairedMismatches(d *DB) float64 {
	var m dto.Metric
	_ = d.metrics.repairedMismatches.Write(&m)
	return m.GetCounter().GetValue()
}

// TestClusterIncrementalRepairCoordinatorDecides resolves sessions whose
// coordinator, node 0, is a participant, as in real sessions: its record
// is the decision. A session it failed stays failed once the records
// expire; one it finalized finalizes even if another peer lost it.
func TestClusterIncrementalRepairCoordinatorDecides(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(200 * time.Millisecond)
	parts := []string{c.addrs[0], c.addrs[1], c.addrs[2]}
	coord := c.nodes[0].proxy
	at := time.Now().Unix()
	later := time.Now().Add(repairSessionKeep + time.Hour)

	// Node 1 promised, then was cut off; the coordinator failed the
	// session on itself and node 2 (node 2's promise failed). A day
	// later both have dropped their records: node 1 must not take their
	// silence for a decision to finalize.
	c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (1, 'x')")
	require.NoError(t, coord.repairStepAs(c.addrs[1], "c0de", parts, at))
	for _, n := range []int{0, 2} {
		_, err := coord.repairStep(c.addrs[n], treeRequest{Op: "prepare", Session: "c0de", Coordinator: c.addrs[0], Participants: parts})
		require.NoError(t, err)
		_, err = coord.repairStep(c.addrs[n], treeRequest{Op: "fail", Session: "c0de"})
		require.NoError(t, err)
		c.nodes[n].proxy.resolveRepairs(later) // drops the ended record
		require.Equal(t, "", stateOf(t, c, n, "c0de"))
	}
	c.nodes[1].proxy.resolveRepairs(later)
	require.Equal(t, sessionFailed, stateOf(t, c, 1, "c0de"))
	s := kvStatus(t, c.nodes[1])
	require.Zero(t, s.PendingBytes)
	require.Zero(t, s.RepairedBytes, "an aborted session is not repaired")

	// All promised; the coordinator finalized itself, then node 2 lost
	// its record: node 1 finalizes, as the coordinator decided.
	c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (2, 'x')")
	for _, n := range []int{0, 1, 2} {
		require.NoError(t, coord.repairStepAs(c.addrs[n], "c0df", parts, at+1))
	}
	_, err := coord.repairStep(c.addrs[0], treeRequest{Op: "finalize", Session: "c0df", RepairedAt: at + 1})
	require.NoError(t, err)
	p2 := c.nodes[2].proxy
	p2.repairMu.Lock()
	delete(p2.repairSessions, "c0df")
	require.NoError(t, p2.saveRepairSessionsLocked())
	p2.repairMu.Unlock()
	c.nodes[1].proxy.resolveRepairs(time.Now().Add(time.Hour))
	require.Equal(t, sessionFinalized, stateOf(t, c, 1, "c0df"))
}

// TestClusterIncrementalRepairCoordinatorPromisesLast stops a session as
// a coordinator crash would once some participants promised: the
// coordinator has not promised (it does last), so it fails the session
// at startup instead of keeping it promised, and its janitor never
// finalizes it from peers that later forget it.
func TestClusterIncrementalRepairCoordinatorPromisesLast(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(200 * time.Millisecond)
	c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (1, 'x')")
	for crashAt := 1; crashAt <= 2; crashAt++ {
		repairCrashAfterPromise = func(n int) bool { return n == crashAt }
		st, err := c.nodes[0].RepairIncremental("ks")
		repairCrashAfterPromise = nil
		require.ErrorIs(t, err, errRepairCrash)
		require.Equal(t, sessionPrepared, stateOf(t, c, 0, st.Session), "after %d promises", crashAt)
		promised := 0
		for _, n := range []int{1, 2} {
			if stateOf(t, c, n, st.Session) == sessionPromised {
				promised++
			}
		}
		require.Equal(t, crashAt, promised)
		_, err = c.nodes[0].proxy.repairStep(c.addrs[0], treeRequest{Op: "fail", Session: st.Session})
		require.NoError(t, err)
	}
}
