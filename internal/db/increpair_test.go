package db

import (
	"fmt"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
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
