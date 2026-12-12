// Package e2e tests the operator's parts against a real cassandra-room
// process: the management API client, the superuser setup and truncation
// over CQL, and a backup and restore through the agent. It runs when
// CASSANDRA_ROOM_BIN names a cassandra-room binary.
package e2e

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/operator/agent"
	"github.com/pbonard/cassandra-room/internal/operator/catalog"
	"github.com/pbonard/cassandra-room/internal/operator/dc"
	"github.com/pbonard/cassandra-room/internal/operator/mgmt"
	"github.com/pbonard/cassandra-room/internal/operator/objstore"
)

func freePort(t *testing.T) int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func session(t *testing.T, port int, user, pass string) (*gocql.Session, error) {
	c := gocql.NewCluster("127.0.0.1")
	c.Port = port
	c.Authenticator = gocql.PasswordAuthenticator{Username: user, Password: pass}
	c.Timeout, c.ConnectTimeout = 10*time.Second, 5*time.Second
	c.DisableInitialHostLookup = true
	return c.CreateSession()
}

func ints(t *testing.T, s *gocql.Session) []int {
	iter := s.Query("SELECT k FROM ks.kv").Iter()
	var out []int
	var k int
	for iter.Scan(&k) {
		out = append(out, k)
	}
	require.NoError(t, iter.Close())
	sort.Ints(out)
	return out
}

func TestAgainstCassandraRoom(t *testing.T) {
	bin := os.Getenv("CASSANDRA_ROOM_BIN")
	if bin == "" {
		t.Skip("CASSANDRA_ROOM_BIN is not set")
	}
	ctx := context.Background()
	native, admin := freePort(t), freePort(t)
	dataDir := t.TempDir()
	// The flags file, as node-init writes it.
	flags := filepath.Join(t.TempDir(), "flags")
	require.NoError(t, os.WriteFile(flags, []byte(fmt.Sprintf("-addr=127.0.0.1:%d\n", native)), 0o644))
	cmd := exec.Command(bin, "-flags-file="+flags, "-data-dir="+dataDir, fmt.Sprintf("-admin-address=127.0.0.1:%d", admin),
		"-authenticator=PasswordAuthenticator", "-authorizer=CassandraAuthorizer", "-cluster-name=e2e",
		"-commitlog-archive-dir=commitlog-archive")
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() })

	m := mgmt.New(nil)
	addr := fmt.Sprintf("127.0.0.1:%d", admin)
	require.Eventually(t, func() bool { ok, _ := m.Ready(ctx, addr); return ok }, 20*time.Second, 100*time.Millisecond)
	node, err := m.Node(ctx, addr)
	require.NoError(t, err)
	require.Equal(t, "NORMAL", node.Status)

	// The superuser, as the data center controller sets it up.
	conn := dc.Conn{Hosts: []string{"127.0.0.1"}, Port: native}
	roles := dc.CQLRoles{}
	require.NoError(t, roles.EnsureSuperuser(ctx, conn, "admin", "s3cret"))
	require.NoError(t, roles.EnsureSuperuser(ctx, conn, "admin", "s3cret"), "idempotent")
	_, err = session(t, native, "cassandra", "cassandra")
	require.Error(t, err, "the default superuser can no longer log in")
	s, err := session(t, native, "admin", "s3cret")
	require.NoError(t, err)
	defer s.Close()
	require.NoError(t, s.Query("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}").Exec())
	require.NoError(t, s.Query("CREATE TABLE ks.kv (k int PRIMARY KEY, v text)").Exec())
	for i := 0; i < 50; i++ {
		require.NoError(t, s.Query("INSERT INTO ks.kv (k, v) VALUES (?, 'x')", i).Exec())
	}
	ks, err := m.Keyspaces(ctx, addr)
	require.NoError(t, err)
	require.Equal(t, []string{"ks"}, ks)
	ring, err := m.Ring(ctx, addr, "ks")
	require.NoError(t, err)
	require.Len(t, ring, 1)

	// Replication, as a data center reads and alters it.
	require.NoError(t, s.Query("CREATE KEYSPACE repl WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}").Exec())
	all, err := roles.Replication(ctx, conn, "admin", "s3cret")
	require.NoError(t, err)
	require.Contains(t, all, "ks")
	require.Equal(t, map[string]int32{"repl": 1}, dc.Factors("datacenter1", all))
	for k := range all {
		require.False(t, dc.SystemKeyspace(k), k)
	}
	changes, problems := dc.PlanReplication("datacenter1", 1, map[string]int32{"*": 1, "repl": 0}, all)
	require.Equal(t, []string{"keyspace repl replicates only to datacenter1: it cannot be removed from it"}, problems)
	require.Empty(t, changes, "ks uses SimpleStrategy")
	require.NoError(t, roles.AlterReplication(ctx, conn, "admin", "s3cret", "repl",
		map[string]string{"class": "org.apache.cassandra.locator.NetworkTopologyStrategy", "datacenter1": "1", "elsewhere": "2"}))
	all, err = roles.Replication(ctx, conn, "admin", "s3cret")
	require.NoError(t, err)
	require.Equal(t, "2", all["repl"]["elsewhere"])
	require.Equal(t, map[string]int32{"repl": 2}, dc.Factors("elsewhere", all))
	require.NoError(t, s.Query("DROP KEYSPACE repl").Exec())

	// Backup through the agent.
	store := objstore.NewMemory()
	newAgent := func() *agent.Agent {
		return &agent.Agent{Store: store, Mgmt: m, MgmtAddr: addr, DataDir: dataDir, Cluster: "e2e", Datacenter: "datacenter1", Pod: "p0"}
	}
	a := newAgent()
	a.StartBackup(agent.BackupRequest{Cluster: "e2e", Datacenter: "datacenter1", Backup: "b1", Pod: "p0"})
	var st agent.Status
	require.Eventually(t, func() bool {
		st, _ = a.BackupStatus("b1")
		return st.Phase == agent.Succeeded || st.Phase == agent.Failed
	},
		20*time.Second, 50*time.Millisecond)
	require.Equal(t, agent.Succeeded, st.Phase, st.Error)
	require.Positive(t, st.Files)

	// Writes after the backup are lost by the restore; those before the
	// point in time come back with a restore to it.
	for i := 50; i < 60; i++ {
		require.NoError(t, s.Query("INSERT INTO ks.kv (k, v) VALUES (?, 'y')", i).Exec())
	}
	time.Sleep(20 * time.Millisecond)
	pit := time.Now()
	time.Sleep(20 * time.Millisecond)
	for i := 60; i < 70; i++ {
		require.NoError(t, s.Query("INSERT INTO ks.kv (k, v) VALUES (?, 'z')", i).Exec())
	}
	require.NoError(t, s.Query("DELETE FROM ks.kv WHERE k = 0").Exec(), "after the point in time")
	require.Len(t, ints(t, s), 69)

	// Restore: download, truncate (as the restore controller does), import.
	a.StartRestore(agent.RestoreRequest{Cluster: "e2e", Datacenter: "datacenter1", Backup: "b1", Pod: "p0"})
	require.Eventually(t, func() bool {
		st, _ = a.RestoreStatus("b1")
		return st.Phase == agent.Downloaded || st.Phase == agent.Failed
	},
		20*time.Second, 50*time.Millisecond)
	require.Equal(t, agent.Downloaded, st.Phase, st.Error)
	require.NoError(t, roles.Truncate(ctx, conn, "admin", "s3cret", []string{"ks.kv"}))
	require.Empty(t, ints(t, s))
	require.NoError(t, a.Import("b1"))
	require.Eventually(t, func() bool {
		st, _ = a.RestoreStatus("b1")
		return st.Phase == agent.Succeeded || st.Phase == agent.Failed
	},
		20*time.Second, 50*time.Millisecond)
	require.Equal(t, agent.Succeeded, st.Phase, st.Error)
	got := ints(t, s)
	require.Len(t, got, 50)
	require.Equal(t, 49, got[49])

	restore := func(a *agent.Agent, req agent.RestoreRequest) {
		t.Helper()
		a.StartRestore(req)
		require.Eventually(t, func() bool {
			st, _ = a.RestoreStatus(req.Backup)
			return st.Phase == agent.Downloaded || st.Phase == agent.Failed
		}, 20*time.Second, 50*time.Millisecond)
		require.Equal(t, agent.Downloaded, st.Phase, st.Error)
		require.NoError(t, roles.Truncate(ctx, conn, "admin", "s3cret", []string{"ks.kv"}))
		require.NoError(t, a.Import(req.Backup))
		require.Eventually(t, func() bool {
			st, _ = a.RestoreStatus(req.Backup)
			return st.Phase == agent.Succeeded || st.Phase == agent.Failed
		}, 20*time.Second, 50*time.Millisecond)
		require.Equal(t, agent.Succeeded, st.Phase, st.Error)
	}

	// To the point in time: the backup, then the commit log up to it.
	restore(newAgent(), agent.RestoreRequest{Cluster: "e2e", Datacenter: "datacenter1", Backup: "b1", Pod: "p0", PointInTime: &pit})
	got = ints(t, s)
	require.Len(t, got, 60)
	require.Equal(t, 0, got[0], "deleted after the point in time")
	require.Equal(t, 59, got[59])

	// Load: the backup through the node as coordinator.
	restore(newAgent(), agent.RestoreRequest{Cluster: "e2e", Datacenter: "datacenter1", Backup: "b1", Pod: "p0", Load: true, Sources: []string{"p0"}, Consistency: "ONE"})
	require.Len(t, ints(t, s), 50)
	segs, err := catalog.CommitLog(ctx, store, "e2e", "datacenter1", "p0")
	require.NoError(t, err)
	require.NotEmpty(t, segs, "the commit log was uploaded")

	// The schema: recorded with a backup, then created again from it once
	// the keyspace is gone, and the backup loaded into it.
	require.NoError(t, s.Query("CREATE TYPE ks.addr (street text, zip int)").Exec())
	require.NoError(t, s.Query("CREATE TABLE ks.people (id int PRIMARY KEY, home frozen<addr>, name text) WITH comment = 'it''s people'").Exec())
	for i := 0; i < 3; i++ {
		require.NoError(t, s.Query("INSERT INTO ks.people (id, home, name) VALUES (?, {street: 'main', zip: 1}, 'p')", i).Exec())
	}
	a = newAgent()
	a.StartBackup(agent.BackupRequest{Cluster: "e2e", Datacenter: "datacenter1", Backup: "b2", Pod: "p0"})
	require.Eventually(t, func() bool {
		st, _ = a.BackupStatus("b2")
		return st.Phase == agent.Succeeded || st.Phase == agent.Failed
	}, 20*time.Second, 50*time.Millisecond)
	require.Equal(t, agent.Succeeded, st.Phase, st.Error)
	schema, err := roles.DescribeSchema(ctx, conn, "admin", "s3cret", []string{"ks", "gone"})
	require.NoError(t, err)
	require.Len(t, schema.Keyspaces, 1, "a keyspace that does not exist is left out")
	k := schema.Keyspaces[0]
	require.Equal(t, "ks", k.Name)
	require.True(t, k.DurableWrites)
	require.Equal(t, map[string]string{"class": "org.apache.cassandra.locator.SimpleStrategy", "replication_factor": "1"}, k.Replication)
	var elems []string
	for _, e := range k.Elements {
		elems = append(elems, e.Type+" "+e.Name)
	}
	require.Equal(t, []string{"type addr", "table kv", "table people"}, elems)

	// A data center the cluster does not have is refused.
	other := *schema
	other.Keyspaces = []catalog.KeyspaceSchema{{Name: "ks2", DurableWrites: true,
		Replication: map[string]string{"class": "org.apache.cassandra.locator.NetworkTopologyStrategy", "dc9": "3"}}}
	_, err = roles.CreateSchema(ctx, conn, "admin", "s3cret", &other, nil)
	var se *dc.SchemaError
	require.ErrorAs(t, err, &se)
	created, err := roles.CreateSchema(ctx, conn, "admin", "s3cret", &other, map[string]int32{"datacenter1": 1})
	require.NoError(t, err)
	require.Equal(t, []string{"ks2"}, created, "with the replication replaced")

	require.NoError(t, s.Query("DROP KEYSPACE ks").Exec())
	created, err = roles.CreateSchema(ctx, conn, "admin", "s3cret", schema, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"ks", "ks.addr", "ks.kv", "ks.people"}, created)
	created, err = roles.CreateSchema(ctx, conn, "admin", "s3cret", schema, nil)
	require.NoError(t, err)
	require.Empty(t, created, "what exists is left as it is")
	again, err := roles.DescribeSchema(ctx, conn, "admin", "s3cret", []string{"ks"})
	require.NoError(t, err)
	require.Equal(t, schema.Keyspaces, again.Keyspaces, "the same schema")

	restore(newAgent(), agent.RestoreRequest{Cluster: "e2e", Datacenter: "datacenter1", Backup: "b2", Pod: "p0", Load: true, Sources: []string{"p0"}, Consistency: "ONE"})
	require.Len(t, ints(t, s), 50)
	var n int
	require.NoError(t, s.Query("SELECT count(*) FROM ks.people").Scan(&n))
	require.Equal(t, 3, n)
	home := map[string]any{}
	require.NoError(t, s.Query("SELECT home FROM ks.people WHERE id = 1").Scan(&home))
	require.Equal(t, map[string]any{"street": "main", "zip": 1}, home)
}
