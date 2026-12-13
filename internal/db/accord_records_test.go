package db

import (
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// accordStat reads a node's Accord stat (system_views.accord_stats).
func (c *testCluster) accordStat(node int, name string) int64 {
	c.t.Helper()
	v := c.values(node, one, "SELECT value FROM system_views.accord_stats WHERE name = ?", name)
	require.Len(c.t, v, 1)
	return int64(binary.BigEndian.Uint64([]byte(v[0])))
}

// TestClusterAccordSyncPointsForgotten: the sync points synchronising
// epochs (one per table created, over its whole range) are forgotten once
// durability rounds cover them, also on tables with no other transaction:
// they piled up for good before, the rounds' bounds being over other ranges
// (each of the node's) and the rounds running only where keys changed.
func TestClusterAccordSyncPointsForgotten(t *testing.T) {
	c := newTestCluster(t, 0)
	c.tweak = func(co *ClusterOptions) { co.AccordDurabilityInterval = 200 * time.Millisecond }
	c.add()
	c.start(0)
	c.waitConverged()
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	for i := 0; i < 20; i++ {
		c.ok(0, quorum, fmt.Sprintf("CREATE TABLE ks.t%d (k int PRIMARY KEY, v int)", i))
	}
	require.Eventually(t, func() bool { return c.accordStat(0, "synced_epoch") == c.accordStat(0, "epoch") }, 10*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool { return c.accordStat(0, "sync_point_records") == 0 }, 20*time.Second, 100*time.Millisecond,
		"finished sync points forgotten (%d kept)", c.accordStat(0, "sync_point_records"))
	// What stays is a bound per range, whatever the number of epochs.
	kept := c.accordStat(0, "commands")
	for i := 0; i < 10; i++ {
		c.ok(0, quorum, fmt.Sprintf("ALTER TABLE ks.t%d ADD x int", i))
		c.ok(0, quorum, "INSERT INTO ks.t0 (k, v) VALUES (?, 0) IF NOT EXISTS", i)
	}
	require.Eventually(t, func() bool {
		return c.accordStat(0, "sync_point_records") == 0 && c.accordStat(0, "commands") <= kept
	}, 20*time.Second, 100*time.Millisecond, "commands back to %d (%d)", kept, c.accordStat(0, "commands"))
}

// TestClusterAccordEpochSyncBackoff: while a quorum of replicas is down,
// the leader does not try to synchronise the new epochs at every tick of
// its progress log (each attempt a sync point left behind: thousands an
// hour); once they are back, the epochs are synchronised and what was left
// is forgotten.
func TestClusterAccordEpochSyncBackoff(t *testing.T) {
	c := newTestCluster(t, 0)
	c.tweak = func(co *ClusterOptions) { co.AccordDurabilityInterval = 200 * time.Millisecond }
	for i := 0; i < 3; i++ {
		c.add()
		c.start(i)
	}
	c.waitConverged()
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.t0 (k int PRIMARY KEY, v int)")
	require.Eventually(t, func() bool { return c.accordStat(0, "synced_epoch") == c.accordStat(0, "epoch") }, 10*time.Second, 50*time.Millisecond)
	c.stop(1)
	c.stop(2)
	require.Eventually(t, func() bool {
		return !c.nodes[0].proxy.g.IsAlive(c.addrs[1]) && !c.nodes[0].proxy.g.IsAlive(c.addrs[2])
	}, 10*time.Second, 20*time.Millisecond)
	for i := 1; i < 4; i++ {
		c.ok(0, one, fmt.Sprintf("CREATE TABLE ks.t%d (k int PRIMARY KEY, v int)", i))
	}
	before := c.accordStat(0, "commands")
	time.Sleep(5 * time.Second)
	during := c.accordStat(0, "commands")
	require.Less(t, c.accordStat(0, "synced_epoch"), c.accordStat(0, "epoch"), "not synchronised without a quorum")
	require.LessOrEqual(t, during-before, int64(5), "attempts while a quorum is down: %d records in 5s", during-before)
	c.start(1)
	c.start(2)
	c.waitConverged()
	require.Eventually(t, func() bool { return c.accordStat(0, "synced_epoch") == c.accordStat(0, "epoch") }, 30*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool { return c.accordStat(0, "sync_point_records") == 0 }, 30*time.Second, 100*time.Millisecond,
		"what was left forgotten (%d kept)", c.accordStat(0, "sync_point_records"))
}
