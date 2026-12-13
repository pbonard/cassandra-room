package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/pbonard/cassandra-room/internal/cluster"
	"net"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/require"
)

// testCluster is a cluster of in-process nodes, each with its own
// in-memory file system that survives restarts.
type testCluster struct {
	dcs   []string // data center per node ("" for the default)
	tweak func(*ClusterOptions)
	// options, if set, adjusts the nodes' options.
	options func(*Options)
	t       testing.TB
	fs      []vfs.FS
	// dirs are the nodes' data directories on disk (vfs.Default), when
	// set; otherwise each node has an in-memory file system.
	dirs  []string
	addrs []string
	nodes []*DB
}

func freeAddr(t testing.TB) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return ln.Addr().String()
}

func newTestCluster(t testing.TB, n int, dcs ...string) *testCluster {
	return newTestClusterWith(t, n, nil, dcs...)
}

// newTestClusterWith is newTestCluster with the nodes' options adjusted.
func newTestClusterWith(t testing.TB, n int, options func(*Options), dcs ...string) *testCluster {
	c := &testCluster{t: t, dcs: dcs, options: options}
	for i := 0; i < n; i++ {
		c.fs = append(c.fs, vfs.NewMem())
		c.addrs = append(c.addrs, freeAddr(t))
		c.nodes = append(c.nodes, nil)
	}
	for i := range c.nodes {
		c.start(i)
	}
	t.Cleanup(func() {
		for _, d := range c.nodes {
			if d != nil {
				d.Close()
			}
		}
	})
	c.waitConverged()
	return c
}

// newTestClusterOnDisk is newTestCluster with the nodes' data on disk, in
// temporary directories.
func newTestClusterOnDisk(t testing.TB, n int) *testCluster {
	c := &testCluster{t: t}
	for i := 0; i < n; i++ {
		c.fs = append(c.fs, vfs.Default)
		c.dirs = append(c.dirs, t.TempDir())
		c.addrs = append(c.addrs, freeAddr(t))
		c.nodes = append(c.nodes, nil)
	}
	for i := range c.nodes {
		c.start(i)
	}
	t.Cleanup(func() {
		for _, d := range c.nodes {
			if d != nil {
				d.Close()
			}
		}
	})
	c.waitConverged()
	return c
}

func (c *testCluster) start(i int) { c.startReplacing(i, "") }

// add adds a node (not started).
func (c *testCluster) add() int {
	c.fs = append(c.fs, vfs.NewMem())
	c.addrs = append(c.addrs, freeAddr(c.t))
	c.nodes = append(c.nodes, nil)
	return len(c.nodes) - 1
}

func (c *testCluster) startReplacing(i int, replace string) {
	d, err := c.open(i, replace, nil)
	require.NoError(c.t, err)
	c.nodes[i] = d
}

func (c *testCluster) open(i int, replace string, hook func(op, unit string) error) (*DB, error) {
	o := Options{FS: c.fs[i], Address: net.IPv4(127, 0, 0, byte(1+i)), StreamHook: hook}
	if i < len(c.dcs) {
		o.DataCenter = c.dcs[i]
	}
	co := &ClusterOptions{
		ListenAddress: c.addrs[i], Seeds: []string{c.addrs[0]}, NumTokens: 8, ReplaceAddress: replace, Messaging: cluster.MessagingOptions{Compress: true},
		Membership:   testMembership(),
		WriteTimeout: time.Second, ReadTimeout: time.Second,
	}
	// ACCORD_TEST_CACHE_BYTES: every node keeps Accord's commands within that
	// budget (1: shrinks every finished command as soon as it may be).
	if v, err := strconv.ParseInt(os.Getenv("ACCORD_TEST_CACHE_BYTES"), 10, 64); err == nil {
		co.AccordCacheBytes = v
	}
	if c.tweak != nil {
		c.tweak(co)
	}
	dir := "db"
	if c.dirs != nil {
		dir = c.dirs[i]
	}
	o = Options{FS: o.FS, Address: o.Address, DataCenter: o.DataCenter, StreamHook: hook, Cluster: co}
	if c.options != nil {
		c.options(&o)
	}
	return Open(dir, o)
}

func (c *testCluster) stop(i int) {
	require.NoError(c.t, c.nodes[i].Close())
	c.nodes[i] = nil
}

// waitConverged waits until every running node sees every running node up.
func (c *testCluster) waitConverged() {
	require.Eventually(c.t, func() bool {
		for i, d := range c.nodes {
			if d == nil {
				continue
			}
			for j, o := range c.nodes {
				if o != nil && i != j && !d.proxy.g.IsAlive(c.addrs[j]) {
					return false
				}
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond)
}

func (c *testCluster) exec(node int, cl primitive.ConsistencyLevel, q string, args ...any) message.Message {
	c.t.Helper()
	s := &session{d: c.nodes[node]}
	p, err := s.d.Prepare("", q)
	if err != nil {
		return ErrorMessage(err)
	}
	vals := make([]*primitive.Value, len(args))
	for i, a := range args {
		switch v := a.(type) {
		case int:
			vals[i] = primitive.NewValue([]byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)})
		case string:
			vals[i] = primitive.NewValue([]byte(v))
		}
	}
	return s.d.Execute(p, &RequestOptions{Values: vals, Consistency: cl})
}

func (c *testCluster) ok(node int, cl primitive.ConsistencyLevel, q string, args ...any) message.Message {
	c.t.Helper()
	res := c.exec(node, cl, q, args...)
	if e, ok := res.(message.Error); ok {
		c.t.Fatalf("node %d: %s: %T %s", node, q, e, e.GetErrorMessage())
	}
	return res
}

func (c *testCluster) values(node int, cl primitive.ConsistencyLevel, q string, args ...any) []string {
	c.t.Helper()
	res := c.ok(node, cl, q, args...).(*message.RowsResult)
	var out []string
	for _, r := range res.Data {
		s := ""
		for i, v := range r {
			if i > 0 {
				s += " "
			}
			if v == nil {
				s += "null"
			} else if len(v) == 4 && res.Metadata.Columns[i].Type.AsCql() == "int" {
				s += fmt.Sprint(int32(be32(v)))
			} else {
				s += string(v)
			}
		}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

const (
	one    = primitive.ConsistencyLevelOne
	quorum = primitive.ConsistencyLevelQuorum
	all    = primitive.ConsistencyLevelAll
)

func TestClusterReplication(t *testing.T) {
	c := newTestCluster(t, 3)
	// A schema change on any node reaches every node.
	c.ok(1, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(2, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	require.Eventually(t, func() bool {
		for _, d := range c.nodes {
			if _, err := d.schema.Load().table("ks", "kv"); err != nil {
				return false
			}
		}
		return true
	}, 5*time.Second, 20*time.Millisecond)
	for i := 0; i < 100; i++ {
		c.ok(i%3, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	// Every node holds every row (RF 3): read locally on each.
	// (QUORUM acknowledges before the third replica has applied a write.)
	for n := range c.nodes {
		require.Eventually(t, func() bool {
			res := c.nodes[n].Execute(mustPrepare(t, c.nodes[n], "SELECT count(*) FROM ks.kv"), &RequestOptions{Consistency: one, local: true})
			return bytes.Equal([]byte{0, 0, 0, 0, 0, 0, 0, 100}, res.(*message.RowsResult).Data[0][0])
		}, 5*time.Second, 10*time.Millisecond, "node %d", n)
	}
	require.Equal(t, []string{"v42"}, c.values(2, all, "SELECT v FROM ks.kv WHERE k = 42"))
	require.Len(t, c.values(0, quorum, "SELECT k FROM ks.kv"), 100)

	// A node goes down: QUORUM still works, ALL is unavailable.
	c.stop(2)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[2]) && !c.nodes[1].proxy.g.IsAlive(c.addrs[2]) },
		5*time.Second, 20*time.Millisecond)
	c.ok(0, quorum, "UPDATE ks.kv SET v = 'missed' WHERE k = 7")
	res := c.exec(0, all, "SELECT v FROM ks.kv WHERE k = 7")
	ue, ok := res.(*message.Unavailable)
	require.True(t, ok, "%v", res)
	require.EqualValues(t, 3, ue.Required)
	require.EqualValues(t, 2, ue.Alive)
	require.Equal(t, []string{"missed"}, c.values(1, quorum, "SELECT v FROM ks.kv WHERE k = 7"))
	// The metadata moves on without it.
	c.ok(1, quorum, "CREATE TABLE ks.later (k int PRIMARY KEY)")
	epoch := c.nodes[0].schema.Load().Epoch

	// It comes back, catches up with the metadata and receives the hint.
	c.start(2)
	c.waitConverged()
	require.GreaterOrEqual(t, c.nodes[2].schema.Load().Epoch, epoch)
	require.NotNil(t, c.nodes[2].schema.Load().Keyspaces["ks"].Tables["later"])
	require.Eventually(t, func() bool {
		res := c.nodes[2].Execute(mustPrepare(t, c.nodes[2], "SELECT v FROM ks.kv WHERE k = 7"), &RequestOptions{Consistency: one, local: true})
		rows := res.(*message.RowsResult).Data
		return len(rows) == 1 && string(rows[0][0]) == "missed"
	}, 10*time.Second, 50*time.Millisecond, "hint replayed")

	// Read repair: a write only one replica has is merged at ALL and
	// repaired on the others.
	// Write to node 0's engine only: the other replicas miss it.
	pr := mustPrepare(t, c.nodes[0], "UPDATE ks.kv SET v = 'local-only' WHERE k = 8")
	mod := pr.state.Load().stmt.(*modification)
	e := &execCtx{d: c.nodes[0], now: time.Now(), cl: one}
	e.nowSec = e.now.Unix()
	mu := &mutation{}
	require.NoError(t, mod.addMutations(e, mu))
	require.NoError(t, c.nodes[0].applyLocal(mu.writes))
	res = c.nodes[1].Execute(mustPrepare(t, c.nodes[1], "SELECT v FROM ks.kv WHERE k = 8"), &RequestOptions{Consistency: one, local: true})
	require.Equal(t, "v8", string(res.(*message.RowsResult).Data[0][0]), "node 1 does not have it yet")
	require.Equal(t, []string{"local-only"}, c.values(1, all, "SELECT v FROM ks.kv WHERE k = 8"))
	for n := range c.nodes {
		res := c.nodes[n].Execute(mustPrepare(t, c.nodes[n], "SELECT v FROM ks.kv WHERE k = 8"), &RequestOptions{Consistency: one, local: true})
		require.Equal(t, "local-only", string(res.(*message.RowsResult).Data[0][0]), "node %d repaired", n)
	}
}

func mustPrepare(t testing.TB, d *DB, q string) *Prepared {
	p, err := d.Prepare("", q)
	require.NoError(t, err)
	return p
}

func TestClusterCountersAndLWT(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.cnt (k int PRIMARY KEY, n counter)")
	c.ok(0, quorum, "CREATE TABLE ks.u (k int PRIMARY KEY, email text)")
	time.Sleep(200 * time.Millisecond)
	// Counter updates from every node go to the partition's leader.
	for i := 0; i < 30; i++ {
		c.ok(i%3, quorum, "UPDATE ks.cnt SET n = n + 1 WHERE k = 1")
	}
	res := c.ok(2, quorum, "SELECT n FROM ks.cnt WHERE k = 1").(*message.RowsResult)
	require.Equal(t, []byte{0, 0, 0, 0, 0, 0, 0, 30}, []byte(res.Data[0][0]))
	// LWT from different coordinators.
	res = c.ok(0, quorum, "INSERT INTO ks.u (k, email) VALUES (1, 'a') IF NOT EXISTS").(*message.RowsResult)
	require.Equal(t, []byte{1}, []byte(res.Data[0][0]))
	res = c.ok(1, quorum, "INSERT INTO ks.u (k, email) VALUES (1, 'b') IF NOT EXISTS").(*message.RowsResult)
	require.Equal(t, []byte{0}, []byte(res.Data[0][0]))
}

var _ = errors.New

func TestClusterBootstrapDecommissionRepair(t *testing.T) {
	c := newTestCluster(t, 2)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 300; i++ {
		c.ok(i%2, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	// A third node joins: it streams the ranges it now owns.
	c.fs = append(c.fs, vfs.NewMem())
	c.addrs = append(c.addrs, freeAddr(t))
	c.nodes = append(c.nodes, nil)
	c.start(2)
	c.waitConverged()
	require.Eventually(t, func() bool {
		for _, d := range c.nodes {
			if len(d.proxy.ring.Load().Nodes()) != 3 {
				return false
			}
		}
		return true
	}, 5*time.Second, 20*time.Millisecond, "every ring has the new node")
	local := func(n int) int {
		res := c.nodes[n].Execute(mustPrepare(t, c.nodes[n], "SELECT count(*) FROM ks.kv"), &RequestOptions{Consistency: one, local: true})
		v := res.(*message.RowsResult).Data[0][0]
		return int(v[7]) | int(v[6])<<8
	}
	require.Greater(t, local(2), 100, "the new node has its share")
	c.checkReplicas(300)
	// The old replicas still hold the ranges they gave away; cleanup
	// leaves each row on its two replicas only.
	require.Greater(t, local(0)+local(1)+local(2), 600)
	for i := range c.nodes {
		n, err := c.nodes[i].Cleanup("ks")
		require.NoError(t, err)
		require.Equal(t, 1, n)
	}
	require.Equal(t, 600, local(0)+local(1)+local(2))
	c.checkReplicas(300)
	require.Len(t, c.values(2, all, "SELECT k FROM ks.kv"), 300)

	// Replicas diverge (writes to node 1's engine only, for keys it
	// replicates); repair syncs them.
	k := c.nodes[1].schema.Load().Keyspaces["ks"]
	replicaOf := func(i int, addr string) bool {
		pk := []byte{byte(i >> 24), byte(i >> 16), byte(i >> 8), byte(i)}
		return containsAddr(c.nodes[1].proxy.ring.Load().Replicas(k.Replication, Token(pk)), addr)
	}
	var diverged []int
	for i := 0; len(diverged) < 20; i++ {
		if !replicaOf(i, c.addrs[1]) {
			continue
		}
		diverged = append(diverged, i)
		pr := mustPrepare(t, c.nodes[1], fmt.Sprintf("UPDATE ks.kv SET v = 'r%d' WHERE k = %d", i, i))
		e := &execCtx{d: c.nodes[1], now: time.Now(), cl: one}
		e.nowSec = e.now.Unix()
		mu := &mutation{}
		require.NoError(t, pr.state.Load().stmt.(*modification).addMutations(e, mu))
		require.NoError(t, c.nodes[1].applyLocal(mu.writes))
	}
	stats, err := c.nodes[1].Repair("ks")
	require.NoError(t, err)
	require.Positive(t, stats.Mismatches)
	for _, i := range diverged {
		for n := range c.nodes {
			if !replicaOf(i, c.addrs[n]) {
				continue
			}
			res := c.nodes[n].Execute(mustPrepare(t, c.nodes[n], fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", i)), &RequestOptions{Consistency: one, local: true})
			require.Equal(t, fmt.Sprint("r", i), string(res.(*message.RowsResult).Data[0][0]), "node %d key %d", n, i)
		}
	}

	// Node 0 is the metadata service: it cannot leave.
	require.Error(t, c.nodes[0].Decommission())
	// Node 1 leaves: its data moves to the others.
	require.NoError(t, c.nodes[1].Decommission())
	require.Equal(t, cluster.StatusLeft, c.nodes[0].schema.Load().Nodes[c.nodes[1].local.HostID].Status)
	c.stop(1)
	require.Equal(t, 2, len(c.nodes[0].proxy.ring.Load().Nodes()))
	require.Equal(t, 300, local(0))
	require.Equal(t, 300, local(2))
	require.Len(t, c.values(2, all, "SELECT k FROM ks.kv"), 300)
}

// checkReplicas checks that every row k < n is stored on each of its
// replicas (read locally on each).
func (c *testCluster) checkReplicas(n int) {
	c.t.Helper()
	var p *proxy
	for _, d := range c.nodes {
		if d != nil {
			p = d.proxy
			break
		}
	}
	k := p.d.schema.Load().Keyspaces["ks"]
	for i := 0; i < n; i++ {
		pk := []byte{byte(i >> 24), byte(i >> 16), byte(i >> 8), byte(i)}
		for _, r := range p.ring.Load().Replicas(k.Replication, Token(pk)) {
			for j, d := range c.nodes {
				if d == nil || c.addrs[j] != r.Addr {
					continue
				}
				res := d.Execute(mustPrepare(c.t, d, fmt.Sprintf("SELECT v FROM ks.kv WHERE k = %d", i)), &RequestOptions{Consistency: one, local: true})
				require.Len(c.t, res.(*message.RowsResult).Data, 1, "row %d on replica %d", i, j)
			}
		}
	}
}

// testMembership is a fast failure detector for tests.
func testMembership() *cluster.Config {
	c := cluster.DefaultConfig()
	c.ProbeInterval, c.ProbeTimeout = 100*time.Millisecond, 50*time.Millisecond
	c.GossipInterval, c.PushPullInterval = 30*time.Millisecond, 500*time.Millisecond
	c.MinSuspicionTimeout = 300 * time.Millisecond
	return &c
}

// TestClusterLWT runs compare-and-set increments of one cell from every
// coordinator at once, on a table outside transactional_mode (Accord with
// interop reads): every applied update is based on the previous one, so
// the final value is the number applied.
func TestClusterLWT(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.c (k int PRIMARY KEY, v int)")
	c.ok(1, quorum, "INSERT INTO ks.c (k, v) VALUES (1, 0) IF NOT EXISTS")
	serial := primitive.ConsistencyLevelSerial
	var applied, unknown atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				res := c.exec(w%3, serial, "SELECT v FROM ks.c WHERE k = 1")
				rows, ok := res.(*message.RowsResult)
				if !ok {
					continue // a timeout under contention
				}
				cur := int(int32(be32(rows.Data[0][0])))
				res = c.exec(w%3, quorum, "UPDATE ks.c SET v = ? WHERE k = 1 IF v = ?", cur+1, cur)
				switch r := res.(type) {
				case *message.RowsResult:
					if r.Data[0][0][0] == 1 {
						applied.Add(1)
					}
				case *message.WriteTimeout:
					// The outcome of a CAS that timed out is unknown: it may
					// be completed by a later round.
					require.Equal(t, primitive.WriteTypeCas, r.WriteType)
					unknown.Add(1)
				default:
					t.Errorf("unexpected %T %v", res, res)
				}
			}
		}()
	}
	wg.Wait()
	require.Positive(t, applied.Load())
	final := c.values(2, serial, "SELECT v FROM ks.c WHERE k = 1")
	v, err := strconv.Atoi(final[0])
	require.NoError(t, err)
	t.Logf("applied %d, unknown outcome %d, final %d", applied.Load(), unknown.Load(), v)
	require.GreaterOrEqual(t, int64(v), applied.Load())
	require.LessOrEqual(t, int64(v), applied.Load()+unknown.Load())
	// The commit is acknowledged at QUORUM; the last replica learns it
	// shortly after.
	for i := range c.nodes {
		require.Eventually(t, func() bool {
			got := c.values(i, one, "SELECT v FROM ks.c WHERE k = 1")
			return len(got) == 1 && got[0] == final[0]
		}, 5*time.Second, 10*time.Millisecond, "node %d", i)
	}

	// One replica down: quorum still decides; two down: unavailable.
	c.stop(2)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[2]) }, 5*time.Second, 20*time.Millisecond)
	cur, err := strconv.Atoi(c.values(0, serial, "SELECT v FROM ks.c WHERE k = 1")[0])
	require.NoError(t, err)
	res := c.ok(0, quorum, "UPDATE ks.c SET v = 1001 WHERE k = 1 IF v = ?", cur).(*message.RowsResult)
	require.Equal(t, []byte{1}, []byte(res.Data[0][0]))
	c.stop(1)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[1]) }, 5*time.Second, 20*time.Millisecond)
	_, ok := c.exec(0, quorum, "UPDATE ks.c SET v = 1002 WHERE k = 1 IF v = 1001").(*message.Unavailable)
	require.True(t, ok)
}

// TestClusterOperations covers the metadata log, reconfiguring the
// metadata service, removing a dead node and replacing one.
func TestClusterOperations(t *testing.T) {
	c := newTestCluster(t, 4)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	for i := 0; i < 200; i++ {
		c.ok(i%4, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i))
	}
	kinds := c.values(1, one, "SELECT kind FROM system_views.cluster_metadata_log")
	require.Contains(t, kinds, "REGISTER")
	require.Contains(t, kinds, "SCHEMA_CHANGE")

	// A three-member metadata service.
	require.NoError(t, c.nodes[1].ReconfigureCMS([]string{c.addrs[0], c.addrs[1], c.addrs[2]}))
	require.Eventually(t, func() bool { return len(c.nodes[3].schema.Load().CMS) == 3 }, 5*time.Second, 10*time.Millisecond)
	// One member at a time, each its own epoch.
	var steps []string
	for _, e := range c.nodes[3].schema.Load().Log {
		if e.Kind == "RECONFIGURE_CMS" {
			steps = append(steps, e.Detail)
		}
	}
	require.ElementsMatch(t, []string{"+" + c.addrs[1], "+" + c.addrs[2]}, steps)
	// Every node holds the log's recent entries, entry by entry.
	for i := range c.nodes {
		require.Eventually(t, func() bool {
			e, ok := c.nodes[i].entryAt(c.nodes[0].schema.Load().Epoch)
			return ok && e.Epoch > 0
		}, 5*time.Second, 10*time.Millisecond)
	}
	require.Len(t, c.values(3, one, "SELECT host_id FROM system_views.cluster_metadata_directory WHERE cms_member = true ALLOW FILTERING"), 3)
	c.ok(2, quorum, "CREATE TABLE ks.other (k int PRIMARY KEY)")

	// Node 3 dies and is removed: its ranges get new replicas.
	c.stop(3)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[3]) }, 5*time.Second, 10*time.Millisecond)
	require.Error(t, c.nodes[0].RemoveNode(c.addrs[1]), "a live node")
	require.NoError(t, c.nodes[0].RemoveNode(c.addrs[3]))
	c.nodes, c.fs, c.addrs = c.nodes[:3], c.fs[:3], c.addrs[:3]
	require.Eventually(t, func() bool { return len(c.nodes[2].proxy.ring.Load().Nodes()) == 3 }, 5*time.Second, 10*time.Millisecond)
	c.checkReplicas(200)

	// Node 2, a metadata service member, dies: the service shrinks to two
	// members (still a quorum of the three), and a new node replaces it.
	c.stop(2)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[2]) }, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, c.nodes[0].ReconfigureCMS([]string{c.addrs[0], c.addrs[1]}))
	oldID := c.nodes[0].schema.Load().nodeByAddr(c.addrs[2]).HostID
	oldTokens := c.nodes[0].schema.Load().nodeByAddr(c.addrs[2]).Tokens
	n := c.add()
	c.startReplacing(n, c.addrs[2])
	c.nodes = []*DB{c.nodes[0], c.nodes[1], c.nodes[n]}
	c.addrs = []string{c.addrs[0], c.addrs[1], c.addrs[n]}
	s := c.nodes[0].schema.Load()
	require.Equal(t, "LEFT", s.Nodes[oldID].Status)
	me := s.Nodes[c.nodes[2].local.HostID]
	require.Equal(t, "NORMAL", me.Status)
	require.ElementsMatch(t, oldTokens, me.Tokens)
	c.checkReplicas(200)
	require.Len(t, c.values(2, all, "SELECT k FROM ks.kv"), 200)
}

// TestClusterEachQuorum checks EACH_QUORUM across two data centers.
func TestClusterEachQuorum(t *testing.T) {
	c := newTestCluster(t, 3, "dc1", "dc1", "dc2")
	each := primitive.ConsistencyLevelEachQuorum
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	for i := 0; i < 20; i++ {
		c.ok(i%3, each, "INSERT INTO ks.kv (k, v) VALUES (?, 'x')", i)
	}
	require.Len(t, c.values(1, each, "SELECT k FROM ks.kv"), 20)
	require.Equal(t, []string{"x"}, c.values(2, each, "SELECT v FROM ks.kv WHERE k = 3"))
	// dc2 down: EACH_QUORUM is unavailable, QUORUM (2 of 3) is not.
	c.stop(2)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[2]) }, 5*time.Second, 10*time.Millisecond)
	_, ok := c.exec(0, each, "INSERT INTO ks.kv (k, v) VALUES (1, 'y')").(*message.Unavailable)
	require.True(t, ok)
	_, ok = c.exec(0, each, "SELECT v FROM ks.kv WHERE k = 1").(*message.Unavailable)
	require.True(t, ok)
	c.ok(0, quorum, "INSERT INTO ks.kv (k, v) VALUES (1, 'y')")
	c.ok(1, primitive.ConsistencyLevelLocalQuorum, "INSERT INTO ks.kv (k, v) VALUES (2, 'y')")
}

// TestClusterForwarding: a write reaches each other data center's replicas
// with one message across, forwarded there (FORWARD_TO), and a replica the
// forwarding node cannot reach is hinted.
func TestClusterForwarding(t *testing.T) {
	c := newTestCluster(t, 6, "dc1", "dc1", "dc1", "dc2", "dc2", "dc2")
	all := primitive.ConsistencyLevelAll
	c.ok(0, all, "CREATE KEYSPACE ks WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3, 'dc2': 3}")
	c.ok(0, all, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	stats := func(i int) cluster.Stats { return c.nodes[i].proxy.m.Stats() }
	relayed := func() (n uint64) {
		for i := 3; i < 6; i++ {
			n += stats(i).Relayed
		}
		return n
	}
	forwards, before := stats(0).Forwards, relayed()
	const writes = 20
	for i := 0; i < writes; i++ {
		c.ok(0, all, "INSERT INTO ks.kv (k, v) VALUES (?, 'x')", i)
	}
	c.checkReplicas(writes)
	require.EqualValues(t, writes, stats(0).Forwards-forwards, "one message to dc2 per write")
	require.EqualValues(t, 2*writes, relayed()-before, "forwarded to the two other replicas there")
	// A batch of two partitions: every node replicates both (RF 3 per data
	// center of 3 nodes), so dc2's replicas receive the same writes, in
	// one message across.
	forwards = stats(0).Forwards
	c.ok(0, all, "BEGIN UNLOGGED BATCH INSERT INTO ks.kv (k, v) VALUES (100, 'b'); INSERT INTO ks.kv (k, v) VALUES (101, 'b') APPLY BATCH")
	require.EqualValues(t, 1, stats(0).Forwards-forwards)
	require.Equal(t, []string{"b"}, c.values(5, all, "SELECT v FROM ks.kv WHERE k = 101"))
	// LOCAL_QUORUM: dc2 still gets the write, forwarded, without waiting.
	c.ok(0, primitive.ConsistencyLevelLocalQuorum, "INSERT INTO ks.kv (k, v) VALUES (200, 'l')")
	require.Eventually(t, func() bool {
		for i := 3; i < 6; i++ {
			res := c.nodes[i].Execute(mustPrepare(t, c.nodes[i], "SELECT v FROM ks.kv WHERE k = 200"), &RequestOptions{Consistency: one, local: true})
			if len(res.(*message.RowsResult).Data) != 1 {
				return false
			}
		}
		return true
	}, 5*time.Second, 20*time.Millisecond)
	// A dc2 replica down during a LOCAL_ONE write is hinted, and gets the
	// write once it is back.
	c.stop(5)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[5]) }, 5*time.Second, 10*time.Millisecond)
	c.ok(0, primitive.ConsistencyLevelLocalOne, "INSERT INTO ks.kv (k, v) VALUES (300, 'h')")
	c.start(5)
	c.waitConverged()
	require.Eventually(t, func() bool {
		res := c.nodes[5].Execute(mustPrepare(t, c.nodes[5], "SELECT v FROM ks.kv WHERE k = 300"), &RequestOptions{Consistency: one, local: true})
		return len(res.(*message.RowsResult).Data) == 1
	}, 20*time.Second, 50*time.Millisecond, "hint replayed")
}

// TestClusterCounters updates counters of many partitions per statement
// (IN, counter batches) from every coordinator concurrently.
func TestClusterCounters(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.cnt (k int PRIMARY KEY, n counter)")
	var wg sync.WaitGroup
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				c.ok(w%3, quorum, "UPDATE ks.cnt SET n = n + 1 WHERE k IN (1, 2, 3, 4, 5, 6, 7, 8)")
				c.ok(w%3, quorum, "BEGIN COUNTER BATCH UPDATE ks.cnt SET n = n + 2 WHERE k = 1; UPDATE ks.cnt SET n = n + 3 WHERE k = 9; UPDATE ks.cnt SET n = n + 1 WHERE k = 1; APPLY BATCH")
			}
		}()
	}
	wg.Wait()
	for n := range c.nodes {
		got := c.values(n, quorum, "SELECT k, n FROM ks.cnt")
		want := []string{}
		for _, k := range []int{5, 1, 2, 8, 9, 3, 4, 7, 6} {
			v := 60
			switch k {
			case 1:
				v = 60 + 180
			case 9:
				v = 180
			}
			want = append(want, fmt.Sprintf("%d %s", k, string([]byte{0, 0, 0, 0, 0, 0, byte(v >> 8), byte(v)})))
		}
		require.ElementsMatch(t, want, got, "node %d", n)
	}
}

// TestClusterResumableBootstrap interrupts a bootstrap and restarts the
// node: it streams only the ranges it had not finished and ends with
// every row.
func TestClusterResumableBootstrap(t *testing.T) {
	c := newTestCluster(t, 2)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(100 * time.Millisecond)
	for i := 0; i < 300; i++ {
		c.ok(i%2, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprint("v", i%10))
	}
	n := c.add()
	var first []string
	_, err := c.open(n, "", func(op, unit string) error {
		if len(first) == 3 {
			return errors.New("injected failure")
		}
		first = append(first, unit)
		return nil
	})
	require.ErrorContains(t, err, "injected failure")
	var second []string
	d, err := c.open(n, "", func(op, unit string) error {
		require.NotContains(t, first, unit, "a finished range is not streamed again")
		second = append(second, unit)
		return nil
	})
	require.NoError(t, err)
	c.nodes[n] = d
	require.NotEmpty(t, second)
	require.Equal(t, "NORMAL", c.nodes[0].schema.Load().Nodes[d.local.HostID].Status)
	require.Eventually(t, func() bool { return len(c.nodes[0].proxy.ring.Load().Nodes()) == 3 }, 5*time.Second, 10*time.Millisecond)
	c.checkReplicas(300)
	_, err = d.readFile(streamProgressFile)
	require.NoError(t, err)
	require.Empty(t, d.progress().m["bootstrap"], "the progress is cleared once joined")
}

// TestClusterHintWindowAndTTL checks that a node down longer than the hint
// window gets no more hints, and that hints expire with their tables'
// gc_grace_seconds.
func TestClusterHintWindowAndTTL(t *testing.T) {
	c := &testCluster{t: t, tweak: func(o *ClusterOptions) { o.MaxHintWindow = 1500 * time.Millisecond }}
	for i := 0; i < 2; i++ {
		c.add()
	}
	for i := range c.nodes {
		c.start(i)
	}
	t.Cleanup(func() {
		for _, d := range c.nodes {
			if d != nil {
				d.Close()
			}
		}
	})
	c.waitConverged()
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	c.ok(0, quorum, "CREATE TABLE ks.short (k int PRIMARY KEY, v text) WITH gc_grace_seconds = 1")
	time.Sleep(100 * time.Millisecond)
	c.stop(1)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[1]) }, 5*time.Second, 10*time.Millisecond)
	c.ok(0, one, "INSERT INTO ks.kv (k, v) VALUES (1, 'hinted')")
	c.ok(0, one, "INSERT INTO ks.short (k, v) VALUES (1, 'expires')")
	time.Sleep(2 * time.Second) // past the window and the short table's gc_grace
	c.ok(0, one, "INSERT INTO ks.kv (k, v) VALUES (2, 'not hinted')")
	c.start(1)
	c.waitConverged()
	local := func(q string) int {
		res := c.nodes[1].Execute(mustPrepare(t, c.nodes[1], q), &RequestOptions{Consistency: one, local: true})
		return len(res.(*message.RowsResult).Data)
	}
	require.Eventually(t, func() bool { return local("SELECT k FROM ks.kv WHERE k = 1") == 1 }, 10*time.Second, 50*time.Millisecond, "the hint within the window is delivered")
	time.Sleep(300 * time.Millisecond)
	require.Zero(t, local("SELECT k FROM ks.kv WHERE k = 2"), "no hint once the node was down past the window")
	require.Zero(t, local("SELECT k FROM ks.short WHERE k = 1"), "the hint expired with gc_grace_seconds")
}

func TestClusterThreadPools(t *testing.T) {
	c := newTestCluster(t, 2)
	rows := c.values(1, one, "SELECT name, active_tasks_limit FROM system_views.thread_pools")
	require.Contains(t, rows, "ReadStage 64")
	require.Contains(t, rows, "StreamingStage 4")
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	for i := 0; i < 50; i++ {
		c.ok(0, quorum, "INSERT INTO ks.kv (k, v) VALUES (?, 'x')", i)
	}
	// Each node reports its primary ranges: together, the whole ring.
	total := 0
	for n := range c.nodes {
		total += len(c.values(n, one, "SELECT range_start FROM system.size_estimates WHERE keyspace_name = 'ks'"))
	}
	require.Equal(t, len(c.nodes[0].proxy.tokenSegments()), total)
}

// TestClusterTracing traces a write and a read on a coordinator: the
// events name the replicas asked and their answers.
func TestClusterTracing(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	time.Sleep(100 * time.Millisecond)
	d := c.nodes[1]
	tr := NewTrace("INSERT", "127.0.0.9", nil)
	res := d.Execute(mustPrepare(t, d, "INSERT INTO ks.kv (k, v) VALUES (1, 'a')"), &RequestOptions{Consistency: quorum, Trace: tr})
	_, isErr := res.(message.Error)
	require.False(t, isErr, "%v", res)
	d.FinishTrace(tr)
	tr2 := NewTrace("SELECT", "127.0.0.9", nil)
	d.Execute(mustPrepare(t, d, "SELECT v FROM ks.kv WHERE k = 1"), &RequestOptions{Consistency: quorum, Trace: tr2})
	d.FinishTrace(tr2)
	events := c.values(1, one, "SELECT activity FROM system_traces.events")
	joined := strings.Join(events, "\n")
	require.Contains(t, joined, "Writing 1 partitions at QUORUM to 3 replicas")
	require.Contains(t, joined, "MUTATION acknowledged by")
	require.Contains(t, joined, "Reading a row at QUORUM")
	require.Len(t, c.values(1, one, "SELECT session_id FROM system_traces.sessions"), 2)
}

// TestClusterAccord runs conditional updates on a transactional_mode
// 'full' table as Accord transactions: concurrent compare-and-set from
// every coordinator, with and without a replica down.
func TestClusterAccord(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.c (k int PRIMARY KEY, v int, l list<int>) WITH transactional_mode = 'full'")
	require.Contains(t, c.values(1, one, "SELECT transactional_mode FROM system_schema.tables WHERE keyspace_name = 'ks' AND table_name = 'c'"), "full")
	res := c.exec(1, quorum, "INSERT INTO ks.c (k, v) VALUES (1, 0) IF NOT EXISTS")
	require.Equal(t, byte(1), res.(*message.RowsResult).Data[0][0][0])
	res = c.exec(2, quorum, "INSERT INTO ks.c (k, v) VALUES (1, 5) IF NOT EXISTS")
	rows := res.(*message.RowsResult)
	require.Equal(t, byte(0), rows.Data[0][0][0], "not applied: the row exists")
	require.Len(t, rows.Data[0], 4, "[applied] and the current row")

	serial := primitive.ConsistencyLevelSerial
	increments := func(nodes []int) int64 {
		var applied atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < 6; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				node := nodes[w%len(nodes)]
				for i := 0; i < 8; i++ {
					res := c.exec(node, serial, "SELECT v FROM ks.c WHERE k = 1")
					rows, ok := res.(*message.RowsResult)
					if !ok {
						continue
					}
					cur := int(int32(be32(rows.Data[0][0])))
					res = c.exec(node, quorum, "UPDATE ks.c SET v = ?, l = l + [?] WHERE k = 1 IF v = ?", cur+1, cur+1, cur)
					switch r := res.(type) {
					case *message.RowsResult:
						if r.Data[0][0][0] == 1 {
							applied.Add(1)
						}
					case *message.WriteTimeout:
						require.Equal(t, primitive.WriteTypeCas, r.WriteType)
					default:
						t.Errorf("unexpected %T %v", res, res)
					}
				}
			}()
		}
		wg.Wait()
		return applied.Load()
	}
	n := increments([]int{0, 1, 2})
	require.Positive(t, n)
	final := c.values(2, serial, "SELECT v FROM ks.c WHERE k = 1")
	v, err := strconv.Atoi(final[0])
	require.NoError(t, err)
	require.GreaterOrEqual(t, int64(v), n, "every acknowledged increment applied")
	// The list holds each successful increment once, in order.
	l := c.values(0, serial, "SELECT l FROM ks.c WHERE k = 1")
	want := binary.BigEndian.AppendUint32(nil, uint32(v))
	for i := 1; i <= v; i++ {
		want = binary.BigEndian.AppendUint32(want, 4)
		want = binary.BigEndian.AppendUint32(want, uint32(i))
	}
	require.Equal(t, []string{string(want)}, l)

	// A replica down: a quorum still commits.
	c.stop(2)
	require.Eventually(t, func() bool { return !c.nodes[0].proxy.g.IsAlive(c.addrs[2]) }, 5*time.Second, 10*time.Millisecond)
	require.Positive(t, increments([]int{0, 1}))

	// It restarts from its journal and catches up: the transactions it
	// missed reach it, and it coordinates again.
	c.start(2)
	require.Positive(t, increments([]int{2}))
	got := c.values(2, serial, "SELECT v FROM ks.c WHERE k = 1")
	require.Eventually(t, func() bool {
		n := c.nodes[2].proxy.accord
		return n != nil
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, c.values(0, serial, "SELECT v FROM ks.c WHERE k = 1"), got)
}

// TestClusterTransactions runs BEGIN TRANSACTION transfers between
// accounts (partitions on different replicas) concurrently from every
// node, with plain reads and writes of the transactional table going
// through Accord: the total never changes and no balance goes negative.
func TestClusterTransactions(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.acct (id int PRIMARY KEY, balance int) WITH transactional_mode = 'full'")
	const accounts = 6
	for i := 0; i < accounts; i++ {
		c.ok(i%3, one, "INSERT INTO ks.acct (id, balance) VALUES (?, 100)", i)
	}
	transfer := `BEGIN TRANSACTION
		LET src = (SELECT balance FROM ks.acct WHERE id = ?);
		IF src.balance >= ? THEN
			UPDATE ks.acct SET balance -= ? WHERE id = ?;
			UPDATE ks.acct SET balance += ? WHERE id = ?;
		END IF
	COMMIT TRANSACTION`
	var wg sync.WaitGroup
	var done atomic.Int64
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				from, to, amt := (w+i)%accounts, (w+2*i+1)%accounts, 10+(i%4)*15
				if from == to {
					continue
				}
				res := c.exec(w%3, quorum, transfer, from, amt, amt, from, amt, to)
				switch r := res.(type) {
				case *message.VoidResult:
					done.Add(1)
				case *message.WriteTimeout:
				default:
					t.Errorf("unexpected %T %v", res, r)
				}
			}
		}()
	}
	wg.Wait()
	require.Positive(t, done.Load())
	total := 0
	for i := 0; i < accounts; i++ {
		v := c.values(i%3, one, "SELECT balance FROM ks.acct WHERE id = ?", i)
		require.Len(t, v, 1)
		b, err := strconv.Atoi(v[0])
		require.NoError(t, err)
		require.GreaterOrEqual(t, b, 0)
		total += b
	}
	require.Equal(t, accounts*100, total, "transfers keep the total")

	// The transaction's SELECT sees a consistent snapshot of two accounts.
	res := c.exec(1, quorum, `BEGIN TRANSACTION
		LET a = (SELECT balance FROM ks.acct WHERE id = 0);
		LET b = (SELECT balance FROM ks.acct WHERE id = 1);
		SELECT a.balance, b.balance;
	COMMIT TRANSACTION`)
	rows := res.(*message.RowsResult)
	require.Len(t, rows.Data, 1)
	require.Equal(t, "a.balance", rows.Metadata.Columns[0].Name)
	// Mixing a transactional and a plain table in a batch is refused.
	c.ok(0, quorum, "CREATE TABLE ks.plain (k int PRIMARY KEY, v int)")
	_, isErr := c.exec(0, quorum, "BEGIN BATCH INSERT INTO ks.acct (id, balance) VALUES (9, 1); INSERT INTO ks.plain (k, v) VALUES (1, 1); APPLY BATCH").(message.Error)
	require.True(t, isErr)
}

// TestClusterAccordJoin runs transactions while a node joins: as a
// pending replica it receives the writes made during its bootstrap, the
// transactions started before the change are witnessed by both
// topologies, and afterwards every replica holds the same balances.
func TestClusterAccordJoin(t *testing.T) {
	c := newTestCluster(t, 2)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.acct (id int PRIMARY KEY, balance int) WITH transactional_mode = 'full'")
	const accounts = 8
	for i := 0; i < accounts; i++ {
		c.ok(i%2, quorum, "INSERT INTO ks.acct (id, balance) VALUES (?, 100)", i)
	}
	transfer := `BEGIN TRANSACTION
		LET src = (SELECT balance FROM ks.acct WHERE id = ?);
		IF src.balance >= ? THEN
			UPDATE ks.acct SET balance -= ? WHERE id = ?;
			UPDATE ks.acct SET balance += ? WHERE id = ?;
		END IF
	COMMIT TRANSACTION`
	n := c.add() // before the workers read c.nodes
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var ok atomic.Int64
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				from, to := (w+i)%accounts, (w+3*i+1)%accounts
				if from == to {
					continue
				}
				if _, isVoid := c.exec(w%2, quorum, transfer, from, 5, 5, from, 5, to).(*message.VoidResult); isVoid {
					ok.Add(1)
				}
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	c.start(n)
	require.Eventually(t, func() bool {
		for _, d := range c.nodes {
			if len(d.proxy.ring.Load().Nodes()) != 3 {
				return false
			}
		}
		return true
	}, 10*time.Second, 20*time.Millisecond, "every ring has the new node")
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	require.Positive(t, ok.Load())
	total := 0
	for i := 0; i < accounts; i++ {
		v := c.values(i%3, one, "SELECT balance FROM ks.acct WHERE id = ?", i)
		b, err := strconv.Atoi(v[0])
		require.NoError(t, err)
		total += b
	}
	require.Equal(t, accounts*100, total)
	// Every replica (the new one included) converges to the same balance.
	ring := c.nodes[0].proxy.ring.Load()
	repl := map[string]string{"class": "SimpleStrategy", "replication_factor": "2"}
	require.Eventually(t, func() bool {
		for i := 0; i < accounts; i++ {
			var seen []string
			for _, r := range ring.Replicas(repl, Token(int32Bytes(i))) {
				node := slices.Index(c.addrs, r.Addr)
				res := c.nodes[node].Execute(mustPrepare(t, c.nodes[node], "SELECT balance FROM ks.acct WHERE id = ?"),
					&RequestOptions{Consistency: one, local: true, Values: []*primitive.Value{primitive.NewValue(int32Bytes(i))}})
				rows, isRows := res.(*message.RowsResult)
				if !isRows || len(rows.Data) != 1 {
					return false
				}
				seen = append(seen, string(rows.Data[0][0]))
			}
			if len(seen) != 2 || seen[0] != seen[1] {
				var who []string
				for _, r := range ring.Replicas(repl, Token(int32Bytes(i))) {
					who = append(who, fmt.Sprint(slices.Index(c.addrs, r.Addr)))
				}
				t.Logf("account %d: %q on %v", i, seen, who)
				for j, d := range c.nodes {
					t.Logf("node %d pending: %v", j, d.proxy.accord.Pending())
				}
				return false
			}
		}
		return true
	}, 15*time.Second, 50*time.Millisecond, "replicas agree")
}

func int32Bytes(i int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(i)) }

// TestClusterAccordReads pages single-partition and range reads of a
// transactional table through Accord, while transactions move values
// between partitions: every complete range read sees the total.
func TestClusterAccordReads(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.acct (id int PRIMARY KEY, balance int) WITH transactional_mode = 'full'")
	c.ok(0, quorum, "CREATE TABLE ks.rows (k int, c int, v int, PRIMARY KEY (k, c)) WITH transactional_mode = 'full'")
	const accounts = 40
	for i := 0; i < accounts; i++ {
		c.ok(i%3, one, "INSERT INTO ks.acct (id, balance) VALUES (?, 10)", i)
	}
	for i := 0; i < 25; i++ {
		c.ok(i%3, one, "INSERT INTO ks.rows (k, c, v) VALUES (1, ?, ?)", i, i)
	}
	pages := func(node int, q string, size int32) (rows [][][]byte, n int) {
		var paging []byte
		for {
			p := mustPrepare(t, c.nodes[node], q)
			res := c.nodes[node].Execute(p, &RequestOptions{Consistency: quorum, PageSize: size, PagingState: paging})
			r, ok := res.(*message.RowsResult)
			require.True(t, ok, "%v", res)
			require.LessOrEqual(t, len(r.Data), int(size))
			rows = append(rows, r.Data...)
			n++
			if len(r.Metadata.PagingState) == 0 {
				return rows, n
			}
			paging = r.Metadata.PagingState
		}
	}
	// A single partition in pages of 10.
	rows, n := pages(1, "SELECT c FROM ks.rows WHERE k = 1", 10)
	require.Len(t, rows, 25)
	require.Equal(t, 3, n)
	// Range reads in pages while transfers run.
	transfer := `BEGIN TRANSACTION
		LET src = (SELECT balance FROM ks.acct WHERE id = ?);
		IF src.balance >= 1 THEN
			UPDATE ks.acct SET balance -= 1 WHERE id = ?;
			UPDATE ks.acct SET balance += 1 WHERE id = ?;
		END IF
	COMMIT TRANSACTION`
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				from, to := (w*7+i)%accounts, (w*7+i*3+1)%accounts
				if from != to {
					c.exec(w, quorum, transfer, from, from, to)
				}
			}
		}()
	}
	for r := 0; r < 5; r++ {
		rows, _ := pages(r%3, "SELECT id, balance FROM ks.acct", 7)
		require.Len(t, rows, accounts, "every account once")
	}
	close(stop)
	wg.Wait()
	rows, _ = pages(2, "SELECT id, balance FROM ks.acct", 1000)
	total := 0
	for _, r := range rows {
		total += int(int32(be32(r[1])))
	}
	require.Equal(t, accounts*10, total)
	// LIMIT across sub-ranges.
	rows, _ = pages(0, "SELECT id FROM ks.acct LIMIT 13", 5)
	require.Len(t, rows, 13)

	// Aggregates over the range: partial states merged across sub-ranges.
	rows, _ = pages(1, "SELECT sum(balance), count(*), avg(balance), min(id), max(id) FROM ks.acct", 5)
	require.Len(t, rows, 1)
	require.Equal(t, accounts*10, int(int32(be32(rows[0][0]))))
	require.Equal(t, uint64(accounts), binary.BigEndian.Uint64(rows[0][1]))
	require.Equal(t, 10, int(int32(be32(rows[0][2]))))
	require.Equal(t, 0, int(int32(be32(rows[0][3]))))
	require.Equal(t, accounts-1, int(int32(be32(rows[0][4]))))
	// GROUP BY partition over the range: one row per partition.
	for k := 2; k <= 6; k++ {
		for ck := 0; ck < k; ck++ {
			c.ok(k%3, one, "INSERT INTO ks.rows (k, c, v) VALUES (?, ?, ?)", k, ck, 1)
		}
	}
	rows, _ = pages(2, "SELECT k, count(*) FROM ks.rows GROUP BY k", 100)
	got := map[int]uint64{}
	for _, r := range rows {
		got[int(int32(be32(r[0])))] = binary.BigEndian.Uint64(r[1])
	}
	require.Equal(t, map[int]uint64{1: 25, 2: 2, 3: 3, 4: 4, 5: 5, 6: 6}, got)
	rows, _ = pages(2, "SELECT k, count(*) FROM ks.rows GROUP BY k LIMIT 4", 100)
	require.Len(t, rows, 4)
	rows, _ = pages(0, "SELECT count(*) FROM ks.rows", 3)
	require.Equal(t, uint64(25+2+3+4+5+6), binary.BigEndian.Uint64(rows[0][0]))
}

// TestClusterInterop checks Accord's interop on tables whose writes bypass
// it: a conditional update reads at QUORUM, so it sees plain QUORUM writes;
// mixed_reads routes plain writes through Accord too.
func TestClusterInterop(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	for _, mode := range []string{"off", "mixed_reads"} {
		tbl := "t_" + mode
		c.ok(0, quorum, "CREATE TABLE ks."+tbl+" (k int PRIMARY KEY, v int) WITH transactional_mode = '"+mode+"'")
		for i := 0; i < 20; i++ {
			c.ok(i%3, quorum, "INSERT INTO ks."+tbl+" (k, v) VALUES (?, ?)", i, i)
			res := c.ok((i+1)%3, quorum, "UPDATE ks."+tbl+" SET v = ? WHERE k = ? IF v = ?", i+100, i, i).(*message.RowsResult)
			require.Equal(t, byte(1), res.Data[0][0][0], "%s: the condition sees the plain write", mode)
			require.Equal(t, []string{strconv.Itoa(i + 100)}, c.values((i+2)%3, quorum, "SELECT v FROM ks."+tbl+" WHERE k = ?", i))
		}
	}
	require.Contains(t, c.values(1, one, "SELECT transactional_mode FROM system_schema.tables WHERE keyspace_name = 'ks' AND table_name = 't_mixed_reads'"), "mixed_reads")
	// mixed_reads takes transactions; off does not.
	c.ok(0, quorum, "BEGIN TRANSACTION LET a = (SELECT v FROM ks.t_mixed_reads WHERE k = 1); UPDATE ks.t_mixed_reads SET v = a.v + 1 WHERE k = 2; COMMIT TRANSACTION")
	require.Equal(t, []string{"102"}, c.values(0, quorum, "SELECT v FROM ks.t_mixed_reads WHERE k = 2"))
	_, isErr := c.exec(0, quorum, "BEGIN TRANSACTION SELECT v FROM ks.t_off WHERE k = 1; COMMIT TRANSACTION").(message.Error)
	require.True(t, isErr)
}

// TestClusterAccordDurability runs Accord's durability rounds (sync points
// applied at every replica) while conditional updates run: the redundancy
// bound advances, records below it are forgotten, and the virtual tables
// report it.
func TestClusterAccordDurability(t *testing.T) {
	c := newTestCluster(t, 0)
	c.tweak = func(co *ClusterOptions) { co.AccordDurabilityInterval = 200 * time.Millisecond }
	for i := 0; i < 3; i++ {
		c.add()
		c.start(i)
	}
	c.waitConverged()
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.c (k int PRIMARY KEY, v int)")
	for i := 0; i < 30; i++ {
		c.ok(i%3, quorum, "INSERT INTO ks.c (k, v) VALUES (?, 0) IF NOT EXISTS", i%10)
		c.ok(i%3, quorum, "UPDATE ks.c SET v = ? WHERE k = ? IF EXISTS", i, i%10)
	}
	stat := func(node int, name string) int64 {
		v := c.values(node, one, "SELECT value FROM system_views.accord_stats WHERE name = ?", name)
		require.Len(t, v, 1)
		return int64(binary.BigEndian.Uint64([]byte(v[0])))
	}
	require.Eventually(t, func() bool {
		for i := 0; i < 3; i++ {
			// Kept: the record of each range's latest bound (the rounds cover
			// every range of the table: the sync point of the epoch that made
			// it is over all of it), and a few more.
			if stat(i, "redundant_bounds") == 0 || stat(i, "sync_point_records") > 0 || stat(i, "commands")-stat(i, "redundant_bounds") > 10 {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond, "durability rounds made the transactions redundant and forgotten")
	total := int64(0)
	for i := 0; i < 3; i++ {
		total += stat(i, "durability_rounds")
	}
	require.Positive(t, total)
	require.Positive(t, stat(0, "fast_path")+stat(0, "slow_path")+stat(0, "medium_path")+stat(1, "fast_path")+stat(1, "slow_path"))
	// Every epoch is synchronised (by sync points over the ranges that
	// changed, run by the leader).
	require.Eventually(t, func() bool {
		for i := 0; i < 3; i++ {
			if stat(i, "synced_epoch") != stat(i, "epoch") {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond, "epochs synchronised")
	// Updates still work after the old records are gone.
	res := c.ok(1, quorum, "UPDATE ks.c SET v = 100 WHERE k = 3 IF v = ?", 23).(*message.RowsResult)
	require.Equal(t, byte(1), res.Data[0][0][0])
	_ = c.values(0, one, "SELECT txn_id, status FROM system_views.accord_txns")
}

// TestClusterAccordReplicaExecution: plain writes to a 'full' table are
// blind single-key writes, which their replicas execute themselves
// (replica-side execution); every node reads each back.
func TestClusterAccordReplicaExecution(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	c.ok(0, quorum, "CREATE TABLE ks.c (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'")
	stat := func(node int, name string) int64 {
		v := c.values(node, one, "SELECT value FROM system_views.accord_stats WHERE name = ?", name)
		require.Len(t, v, 1)
		return int64(binary.BigEndian.Uint64([]byte(v[0])))
	}
	// Once the cluster's epochs are synchronised, phases span one epoch
	// and uncontended writes take the fast path.
	synced := func() {
		require.Eventually(t, func() bool {
			for i := 0; i < 3; i++ {
				if stat(i, "synced_epoch") != stat(i, "epoch") {
					return false
				}
			}
			return true
		}, 30*time.Second, 100*time.Millisecond, "epochs synchronised")
	}
	synced()
	for i := 0; i < 20; i++ {
		c.ok(i%3, quorum, "INSERT INTO ks.c (k, v) VALUES (?, ?)", i, 10*i)
	}
	t.Logf("fast %d slow %d medium %d", stat(0, "fast_path")+stat(1, "fast_path")+stat(2, "fast_path"),
		stat(0, "slow_path")+stat(1, "slow_path")+stat(2, "slow_path"), stat(0, "medium_path")+stat(1, "medium_path")+stat(2, "medium_path"))
	var coordinated, executed int64
	for i := 0; i < 3; i++ {
		coordinated += stat(i, "replica_executed")
		executed += stat(i, "executed_here")
	}
	require.Positive(t, coordinated, "uncontended plain writes executed on their replicas")
	require.GreaterOrEqual(t, executed, 2*coordinated)
	// Each write is read back from every coordinator (reads of 'full'
	// tables are Accord transactions too).
	for i := 0; i < 20; i++ {
		for node := 0; node < 3; node++ {
			require.Equal(t, []string{fmt.Sprint(10 * i)}, c.values(node, one, "SELECT v FROM ks.c WHERE k = ?", i))
		}
	}

	// Writes each node would compute differently (a uuid(), now(), or a
	// list operation reading the row) are executed by their coordinator
	// only: every node, reading its own replica first, sees one value.
	c.ok(0, quorum, "CREATE TABLE ks.u (k int PRIMARY KEY, id uuid, t timeuuid, l list<int>) WITH transactional_mode = 'full'")
	synced()
	c.ok(0, quorum, "INSERT INTO ks.u (k, l) VALUES (0, [1, 2, 3])")
	before := int64(0)
	for i := 0; i < 3; i++ {
		before += stat(i, "replica_executed")
	}
	require.Greater(t, before, int64(0))
	c.ok(1, quorum, "INSERT INTO ks.u (k, id) VALUES (100, 5fc03087-d265-11e7-b8c6-83e29cd24f4c)")
	ctrl := int64(0)
	for i := 0; i < 3; i++ {
		ctrl += stat(i, "replica_executed")
	}
	require.Equal(t, before+1, ctrl, "a plain write to the table is replica-executed")
	before = 0
	for i := 0; i < 3; i++ {
		before += stat(i, "replica_executed")
	}
	for i := 1; i <= 10; i++ {
		c.ok(i%3, quorum, "INSERT INTO ks.u (k, id, t) VALUES (?, uuid(), now())", i)
		c.ok(i%3, quorum, "UPDATE ks.u SET l[0] = ? WHERE k = 0", i)
	}
	after := int64(0)
	for i := 0; i < 3; i++ {
		after += stat(i, "replica_executed")
	}
	require.Equal(t, before, after, "not executed by the replicas")
	for i := 1; i <= 10; i++ {
		first := c.values(0, one, "SELECT id, t FROM ks.u WHERE k = ?", i)
		require.Len(t, first, 1)
		for node := 1; node < 3; node++ {
			require.Equal(t, first, c.values(node, one, "SELECT id, t FROM ks.u WHERE k = ?", i))
		}
	}
	// [10, 2, 3], as the protocol encodes a list.
	list := binary.BigEndian.AppendUint32(nil, 3)
	for _, v := range []uint32{10, 2, 3} {
		list = binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(list, 4), v)
	}
	for node := 0; node < 3; node++ {
		require.Equal(t, []string{string(list)}, c.values(node, one, "SELECT l FROM ks.u WHERE k = 0"))
	}
}
