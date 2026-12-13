package db

import (
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"
)

// TestClusterAccordSingleNodeAfterSchemaChanges: a data center of one node
// (as the operator runs it: a cluster, so conditional writes go through
// Accord), its keyspaces created, then many tables, rows copied in with their
// timestamps and TTLs, and the same ALTER TABLE ... ADD IF NOT EXISTS run at
// every application start. Conditional writes must keep working through all
// of it, and after a restart; every epoch must get synchronised.
func TestClusterAccordSingleNodeAfterSchemaChanges(t *testing.T) {
	c := newTestCluster(t, 0)
	c.dcs = []string{"dc1"}
	c.tweak = func(co *ClusterOptions) { co.AccordDurabilityInterval = 200 * time.Millisecond }
	c.add()
	c.start(0)
	c.waitConverged()

	stat := func(name string) int64 {
		t.Helper()
		v := c.values(0, one, "SELECT value FROM system_views.accord_stats WHERE name = ?", name)
		require.Len(t, v, 1)
		return int64(binary.BigEndian.Uint64([]byte(v[0])))
	}
	stats := func() string {
		return fmt.Sprintf("epoch %d, synced_epoch %d, commands %d, fast %d, slow %d, timeouts %d, recoveries %d",
			stat("epoch"), stat("synced_epoch"), stat("commands"), stat("fast_path"), stat("slow_path"), stat("timeouts"), stat("recoveries"))
	}
	n := 0
	// cas runs conditional writes on every keyspace: they must be applied.
	cas := func(step string) {
		t.Helper()
		for _, ks := range []string{"production", "holidayfriend"} {
			n++
			email := fmt.Sprintf("probe-%d", n)
			res := c.exec(0, quorum, fmt.Sprintf("INSERT INTO %s.member_by_email (email, id, email_verified) VALUES (?, ?, false) IF NOT EXISTS", ks), email, n)
			rows, ok := res.(*message.RowsResult)
			require.True(t, ok, "%s: %s: INSERT ... IF NOT EXISTS: %T %v (%s)", step, ks, res, res, stats())
			require.Equal(t, byte(1), rows.Data[0][0][0], "%s: %s: not applied", step, ks)
			res = c.exec(0, quorum, fmt.Sprintf("UPDATE %s.member_by_email SET email_verified = true WHERE email = ? IF email_verified = false", ks), email)
			rows, ok = res.(*message.RowsResult)
			require.True(t, ok, "%s: %s: UPDATE ... IF: %T %v (%s)", step, ks, res, res, stats())
			require.Equal(t, byte(1), rows.Data[0][0][0], "%s: %s: not applied", step, ks)
		}
		t.Logf("%s: conditional writes ok (%s)", step, stats())
	}
	synced := func(step string) {
		t.Helper()
		require.Eventually(t, func() bool { return stat("synced_epoch") == stat("epoch") }, 30*time.Second, 100*time.Millisecond,
			"%s: epochs synchronised (%s)", step, stats())
	}

	for _, ks := range []string{"production", "holidayfriend"} {
		c.ok(0, quorum, fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': '1'}", ks))
		c.ok(0, quorum, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.member_by_email (email text PRIMARY KEY, id int, email_verified boolean)", ks))
	}
	cas("keyspaces created")

	// The migration: about 45 tables, then their rows with the source's
	// timestamps and TTLs.
	for i := 0; i < 22; i++ {
		for _, ks := range []string{"production", "holidayfriend"} {
			c.ok(0, quorum, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.t%d (k int, ck int, v text, PRIMARY KEY ((k), ck)) WITH CLUSTERING ORDER BY (ck DESC) AND default_time_to_live = 0", ks, i))
		}
	}
	cas("tables created")
	for i := 0; i < 22; i++ {
		for _, ks := range []string{"production", "holidayfriend"} {
			for r := 0; r < 20; r++ {
				c.ok(0, quorum, fmt.Sprintf("INSERT INTO %s.t%d (k, ck, v) VALUES (?, ?, 'v') USING TIMESTAMP 1700000000000000 AND TTL 2592000", ks, i), r%5, r)
			}
		}
	}
	cas("rows copied")
	synced("rows copied")

	// The applications' start, again and again: the column exists already.
	for i := 0; i < 10; i++ {
		for _, ks := range []string{"production", "holidayfriend"} {
			c.ok(0, quorum, fmt.Sprintf("ALTER TABLE %s.member_by_email ADD IF NOT EXISTS id int", ks))
			c.ok(0, quorum, fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.member_by_email (email text PRIMARY KEY, id int, email_verified boolean)", ks))
		}
	}
	cas("applications started")
	// A new column, as an application's new version adds one.
	for _, ks := range []string{"production", "holidayfriend"} {
		c.ok(0, quorum, fmt.Sprintf("ALTER TABLE %s.member_by_email ADD IF NOT EXISTS role text", ks))
	}
	cas("column added")
	synced("column added")

	// Some time with durability rounds, then a restart.
	time.Sleep(2 * time.Second)
	cas("after durability rounds")
	c.stop(0)
	c.start(0)
	c.waitConverged()
	cas("after a restart")
	synced("after a restart")

	// A schema change after the restart.
	for _, ks := range []string{"production", "holidayfriend"} {
		c.ok(0, quorum, fmt.Sprintf("ALTER TABLE %s.member_by_email ADD IF NOT EXISTS phone text", ks))
	}
	cas("column added after the restart")
	synced("column added after the restart")
	c.stop(0)
	c.start(0)
	c.waitConverged()
	cas("after a second restart")

	// A pod gets a new IP when it is recreated: the node restarts at
	// another address, its own seed.
	for i := 0; i < 3; i++ {
		c.stop(0)
		c.addrs[0] = freeAddr(t)
		c.start(0)
		c.waitConverged()
		cas(fmt.Sprintf("after restart %d at a new address", i+1))
		synced(fmt.Sprintf("after restart %d at a new address", i+1))
		time.Sleep(time.Second)
	}
}

// TestClusterAccordSingleNodeNewAddress: a node alone in its cluster,
// restarted at another address (a recreated pod's new IP), still runs
// conditional writes. Accord knows nodes by address: the epoch before the
// change, not yet synchronised, has the old address as its only replica, and
// every transaction (the sync point that would synchronise it too) must reach
// a quorum of it, which nothing answers.
func TestClusterAccordSingleNodeNewAddress(t *testing.T) {
	c := newTestCluster(t, 1)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	c.ok(0, quorum, "CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
	c.ok(0, quorum, "INSERT INTO ks.t (k, v) VALUES (0, 0) IF NOT EXISTS")
	c.stop(0)
	c.addrs[0] = freeAddr(t)
	c.start(0)
	c.waitConverged()
	res := c.exec(0, quorum, "INSERT INTO ks.t (k, v) VALUES (1, 0) IF NOT EXISTS")
	rows, ok := res.(*message.RowsResult)
	require.True(t, ok, "after a restart at a new address: %T %v", res, res)
	require.Equal(t, byte(1), rows.Data[0][0][0])
}
