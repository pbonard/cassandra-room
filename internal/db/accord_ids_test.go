package db

import (
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/accord"
	"github.com/pbonard/cassandra-room/internal/cluster"
)

// casApplied runs a conditional write at a node and requires it applied.
func (c *testCluster) casApplied(node int, q string, args ...any) {
	c.t.Helper()
	res := c.exec(node, quorum, q, args...)
	rows, ok := res.(*message.RowsResult)
	require.True(c.t, ok, "node %d: %s: %T %v", node, q, res, res)
	require.Equal(c.t, byte(1), rows.Data[0][0][0], "node %d: %s: not applied", node, q)
}

// TestClusterAccordNewAddressThreeNodes: in a cluster of three, a replica
// restarted at another address (a recreated pod's new IP), then the seed,
// stay replicas of the epochs before: conditional writes go on from every
// node.
func TestClusterAccordNewAddressThreeNodes(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
	k := 0
	casAll := func() {
		t.Helper()
		for i := range c.nodes {
			k++
			c.casApplied(i, "INSERT INTO ks.t (k, v) VALUES (?, 0) IF NOT EXISTS", k)
			c.casApplied(i, "UPDATE ks.t SET v = 1 WHERE k = ? IF v = 0", k)
		}
	}
	casAll()
	for _, i := range []int{2, 0} {
		c.stop(i)
		c.addrs[i] = freeAddr(t)
		c.start(i)
		c.waitConverged()
		casAll()
	}
}

// TestAccordAddressHistory: an address maps to the node that had it at an
// epoch, also once another node took it over.
func TestAccordAddressHistory(t *testing.T) {
	d := &DB{}
	h := &d.schemas
	node := func(host, addr string) map[string]*cluster.Node {
		return map[string]*cluster.Node{host: {HostID: host, Addr: addr}}
	}
	h.recordAddrsLocked(5, node("host-a", "10.0.0.1:7000"))
	h.recordAddrsLocked(6, node("host-a", "10.0.0.1:7000")) // unchanged: no record
	h.recordAddrsLocked(8, node("host-a", "10.0.0.2:7000"))
	h.recordAddrsLocked(9, node("host-b", "10.0.0.1:7000")) // the old address, reused
	require.Len(t, h.addrs, 3)
	require.Equal(t, "", d.hostAtAddr("10.0.0.1:7000", 4))
	require.Equal(t, "host-a", d.hostAtAddr("10.0.0.1:7000", 5))
	require.Equal(t, "host-a", d.hostAtAddr("10.0.0.1:7000", 8))
	require.Equal(t, "host-b", d.hostAtAddr("10.0.0.1:7000", 9))
	require.Equal(t, "host-b", d.hostAtAddr("10.0.0.1:7000", 0))
	require.Equal(t, "host-a", d.hostAtAddr("10.0.0.2:7000", 0))
	require.Equal(t, "", d.hostAtAddr("10.0.0.3:7000", 0))
	// Records come in out of order from the log at startup: kept by epoch.
	h.recordAddrsLocked(3, node("host-c", "10.0.0.3:7000"))
	require.Equal(t, int64(3), h.addrs[0].Epoch)
	require.Equal(t, "host-c", d.hostAtAddr("10.0.0.3:7000", 4))
}

// TestClusterAccordIDs: Accord knows a node by host id; once it restarted
// at another address, the old address (in transaction ids of the older
// form) maps to it as of the epochs it had it, messages to it go to the new
// one, and those from the new one are its.
func TestClusterAccordIDs(t *testing.T) {
	c := newTestCluster(t, 1)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	host := c.nodes[0].local.HostID
	p := c.nodes[0].proxy
	require.Equal(t, accord.NodeID(host), p.accord.ID())
	before := c.nodes[0].schema.Load().Epoch
	old := c.addrs[0]
	c.stop(0)
	c.addrs[0] = freeAddr(t)
	c.start(0)
	c.waitConverged()
	p = c.nodes[0].proxy
	require.Equal(t, accord.NodeID(host), p.accord.ID())
	require.Eventually(t, func() bool { return c.nodes[0].schema.Load().Nodes[host].Addr == c.addrs[0] }, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, accord.NodeID(host), p.accordCanonical(accord.NodeID(old), before), "the old address, at an epoch it had it")
	require.Equal(t, accord.NodeID(host), p.accordCanonical(accord.NodeID(host), before))
	require.Equal(t, accord.NodeID("10.9.9.9:7000"), p.accordCanonical("10.9.9.9:7000", before), "an address no node had")
	require.Equal(t, c.addrs[0], p.accordAddr(accord.NodeID(host)))
	require.Equal(t, c.addrs[0], p.accordAddr(accord.NodeID(old)), "an old-form id is sent to its node's address")
	require.Equal(t, accord.NodeID(host), p.accordIDAt(c.addrs[0]))
}

// TestClusterAccordPrivilegedNeedsEveryNode: the privileged coordinator
// path is used only while every node gossips that it knows Accord nodes by
// host id; a node that does not (an older version during a rolling
// upgrade) turns it off, and conditional writes go on without it.
func TestClusterAccordPrivilegedNeedsEveryNode(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
	privileged := func(i int) bool { return c.nodes[i].proxy.accordPrivileged() }
	require.Eventually(t, func() bool { return privileged(0) && privileged(1) && privileged(2) }, 10*time.Second, 20*time.Millisecond)
	c.nodes[2].proxy.g.Update(func(st *cluster.EndpointState) { st.AccordHostIDs = false })
	require.Eventually(t, func() bool { return !privileged(0) && !privileged(1) }, 10*time.Second, 20*time.Millisecond)
	require.True(t, privileged(2), "a node judges the others only")
	c.casApplied(0, "INSERT INTO ks.t (k, v) VALUES (1, 0) IF NOT EXISTS")
	c.casApplied(1, "UPDATE ks.t SET v = 1 WHERE k = 1 IF v = 0")
	c.nodes[2].proxy.g.Update(func(st *cluster.EndpointState) { st.AccordHostIDs = true })
	require.Eventually(t, func() bool { return privileged(0) && privileged(1) }, 10*time.Second, 20*time.Millisecond)
	c.casApplied(0, "UPDATE ks.t SET v = 2 WHERE k = 1 IF v = 1")
}
