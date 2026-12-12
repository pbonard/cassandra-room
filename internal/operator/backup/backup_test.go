package backup_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/pbonard/cassandra-room/internal/operator/agent"
	"github.com/pbonard/cassandra-room/internal/operator/backup"
	"github.com/pbonard/cassandra-room/internal/operator/catalog"
	"github.com/pbonard/cassandra-room/internal/operator/cluster"
	"github.com/pbonard/cassandra-room/internal/operator/dc"
	"github.com/pbonard/cassandra-room/internal/operator/mgmt"
	"github.com/pbonard/cassandra-room/internal/operator/objstore"
	"github.com/pbonard/cassandra-room/internal/operator/remote"
	"github.com/pbonard/cassandra-room/internal/operator/testenv"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

// node is a node's data for the agents: its sstables, and what it
// imported.
type node struct {
	mgmt.Client
	dir      string
	mu       sync.Mutex
	imported []string
	loaded   []string
}

func (n *node) Load(_ context.Context, _, keyspace, table string, files []string, _ string) (mgmt.LoadResult, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, f := range files {
		b, _ := os.ReadFile(f)
		n.loaded = append(n.loaded, keyspace+"."+table+":"+string(b))
	}
	return mgmt.LoadResult{Entries: int64(len(files))}, nil
}

func (n *node) Node(context.Context, string) (mgmt.NodeInfo, error) {
	return mgmt.NodeInfo{HostID: "h-" + filepath.Base(n.dir), Status: "NORMAL"}, nil
}

func (n *node) Snapshot(_ context.Context, _, _ string, _ []string) ([]mgmt.SnapshotTable, error) {
	files, _ := filepath.Glob(filepath.Join(n.dir, "*.sst"))
	return []mgmt.SnapshotTable{{Keyspace: "ks", Table: "t1", ID: "x", Files: files}}, nil
}

func (n *node) ClearSnapshot(context.Context, string, string) error { return nil }

func (n *node) Import(_ context.Context, _, keyspace, table string, files []string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, f := range files {
		b, _ := os.ReadFile(f)
		n.imported = append(n.imported, keyspace+"."+table+":"+string(b))
	}
	return nil
}

// agents creates an agent per address on first use, with its own data.
type agents struct {
	agent.Local
	mu    sync.Mutex
	store objstore.Store
	root  string
	nodes map[string]*node
}

func (a *agents) ensure(addr string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.nodes[addr] != nil {
		return
	}
	dir := filepath.Join(a.root, strings.ReplaceAll(addr, ":", "_"))
	_ = os.MkdirAll(dir, 0o755)
	_ = os.WriteFile(filepath.Join(dir, "1.sst"), []byte("data of "+addr), 0o644)
	n := &node{dir: dir}
	a.nodes[addr] = n
	a.Set(addr, &agent.Agent{Store: a.store, Mgmt: n, MgmtAddr: addr, DataDir: filepath.Join(dir, "agent")})
}

func (a *agents) StartBackup(ctx context.Context, addr string, req agent.BackupRequest) (agent.Status, error) {
	a.ensure(addr)
	return a.Local.StartBackup(ctx, addr, req)
}

func (a *agents) BackupStatus(ctx context.Context, addr, backup string) (agent.Status, error) {
	a.ensure(addr)
	return a.Local.BackupStatus(ctx, addr, backup)
}

func (a *agents) RestoreStatus(ctx context.Context, addr, backup string) (agent.Status, error) {
	a.ensure(addr)
	return a.Local.RestoreStatus(ctx, addr, backup)
}

func (a *agents) StartRestore(ctx context.Context, addr string, req agent.RestoreRequest) (agent.Status, error) {
	a.ensure(addr)
	return a.Local.StartRestore(ctx, addr, req)
}

func TestBackupRestoreSchedule(t *testing.T) {
	env, s := testenv.StartEnv(t)
	f := testenv.NewFakeCluster()
	store := objstore.NewMemory()
	ag := &agents{store: store, root: t.TempDir(), nodes: map[string]*node{}}
	c := testenv.StartManager(t, env, s, f, func(mgr ctrl.Manager) error {
		rem := &remote.Clients{Local: mgr.GetClient(), Scheme: s, Namespace: "bk"}
		cp := backup.ControlPlane{Client: mgr.GetClient(), Scheme: s, Recorder: mgr.GetEventRecorderFor("backup"), Remote: rem}
		common := backup.Common{Client: mgr.GetClient(), Scheme: s, Recorder: mgr.GetEventRecorderFor("backup"),
			Agents: func(context.Context, *v1.CassandraRoomDatacenter) (agent.Client, error) { return ag, nil },
			Store:  func(context.Context, *v1.CassandraRoomDatacenter) (objstore.Store, error) { return store, nil }, Roles: f.Roles(),
			CollectGrace: time.Nanosecond}
		for _, r := range []interface{ SetupWithManager(ctrl.Manager) error }{
			&cluster.Reconciler{Client: mgr.GetClient(), Scheme: s, Recorder: mgr.GetEventRecorderFor("cluster"), Remote: rem},
			&backup.BackupReconciler{ControlPlane: cp}, &backup.ScheduleReconciler{ControlPlane: cp}, &backup.RestoreReconciler{ControlPlane: cp},
			&backup.DatacenterBackupReconciler{Common: common}, &backup.DatacenterRestoreReconciler{Common: common},
		} {
			if err := r.SetupWithManager(mgr); err != nil {
				return err
			}
		}
		return nil
	})
	ctx := context.Background()
	ns := "bk"
	testenv.Namespace(t, c, ns)
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: ns}, Spec: v1.CassandraRoomClusterSpec{
		Image: "x", Datacenters: []v1.DatacenterTemplate{{Name: "dc1", Size: 2}}, Backup: &v1.S3Storage{Bucket: "b"}}}))
	require.Eventually(t, func() bool {
		cl := &v1.CassandraRoomCluster{}
		return c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "c1"}, cl) == nil && cl.Status.Phase == v1.PhaseReady
	}, 30*time.Second, 100*time.Millisecond)

	// The schema the data center describes: ks is backed up, other is not.
	ksSchema := catalog.KeyspaceSchema{Name: "ks", DurableWrites: true,
		Replication: map[string]string{"class": "org.apache.cassandra.locator.NetworkTopologyStrategy", "dc1": "2"},
		Elements:    []catalog.SchemaElement{{Type: "table", Name: "t1", CQL: "CREATE TABLE ks.t1 (k int PRIMARY KEY);"}}}
	f.SetSchema(catalog.Schema{Keyspaces: []catalog.KeyspaceSchema{ksSchema, {Name: "other"}}})

	// Backup.
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomBackup{ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: ns}, Spec: v1.CassandraRoomBackupSpec{Cluster: "c1"}}))
	waitPhase(t, c, &v1.CassandraRoomBackup{}, ns, "b1", v1.BackupSucceeded, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomBackup).Status.Phase })
	b := &v1.CassandraRoomBackup{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "b1"}, b))
	require.Len(t, b.Status.Datacenters, 1)
	require.Equal(t, int32(2), b.Status.Datacenters[0].Done)
	var idx catalog.Index
	require.NoError(t, catalog.GetJSON(ctx, store, catalog.IndexKey("c1", "b1", "dc1"), &idx))
	require.ElementsMatch(t, []string{"c1-dc1-rack1-0", "c1-dc1-rack1-1"}, idx.Pods)
	// Its schema: the keyspaces backed up.
	var schema catalog.Schema
	require.NoError(t, catalog.GetJSON(ctx, store, catalog.SchemaKey("c1", "b1", "dc1"), &schema))
	require.Equal(t, []catalog.KeyspaceSchema{ksSchema}, schema.Keyspaces)
	// (Recorded once per completion: a reconcile on a stale cache may
	// record it again, which overwrites it.)
	require.NotEmpty(t, f.Described())
	for _, ks := range f.Described() {
		require.Equal(t, []string{"ks"}, ks)
	}

	// Restore: truncate, then each node imports its own files.
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c1", Backup: "b1"}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r1", v1.BackupSucceeded, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	require.Equal(t, []string{"ks.t1"}, f.Truncated())
	// The schema was created (what exists is left alone) before truncating.
	created := f.CreatedSchemas()
	require.Len(t, created, 1)
	require.Equal(t, []catalog.KeyspaceSchema{ksSchema}, created[0].Schema.Keyspaces)
	require.Nil(t, created[0].Replication)
	ag.mu.Lock()
	require.Len(t, ag.nodes, 2)
	for addr, n := range ag.nodes {
		require.Equal(t, []string{"ks.t1:data of " + addr}, n.imported, "%s restored its own data", addr)
	}
	ag.mu.Unlock()

	// Deleting a restore deletes its data centers' parts.
	require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "r1-dc1"}, &v1.DatacenterRestore{}))
	require.NoError(t, c.Delete(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: ns}}))
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "r1-dc1"}, &v1.DatacenterRestore{})) &&
			apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "r1"}, &v1.CassandraRoomRestore{}))
	}, 10*time.Second, 50*time.Millisecond)

	// Restoring the same backup again restores it again: the agents' jobs
	// are the restore's, not the backup's (which would find r1's done).
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r1-again", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c1", Backup: "b1"}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r1-again", v1.BackupSucceeded, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	require.Equal(t, []string{"ks.t1", "ks.t1"}, f.Truncated())
	ag.mu.Lock()
	for addr, n := range ag.nodes {
		require.Equal(t, []string{"ks.t1:data of " + addr, "ks.t1:data of " + addr}, n.imported, "%s imported again", addr)
	}
	ag.mu.Unlock()

	// A restore of a backup that does not exist fails.
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r2", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c1", Backup: "nope"}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r2", v1.BackupFailed, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	// A point in time needs commit log archiving, and import.
	pit := metav1.Now()
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r3", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c1", Backup: "b1", PointInTime: &pit}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r3", v1.BackupFailed, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	// With Load, the API server refuses it (the CRD's validation rules).
	err := c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r4", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c1", Backup: "b1", Mode: v1.RestoreLoad, PointInTime: &pit}})
	require.True(t, apierrors.IsInvalid(err), "%v", err)

	// Load into another cluster of another topology: c1's backup (two
	// nodes) through c2's three nodes.
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomCluster{ObjectMeta: metav1.ObjectMeta{Name: "c2", Namespace: ns}, Spec: v1.CassandraRoomClusterSpec{
		Image: "x", Datacenters: []v1.DatacenterTemplate{{Name: "east", Size: 3}}, Backup: &v1.S3Storage{Bucket: "b"}}}))
	require.Eventually(t, func() bool {
		cl := &v1.CassandraRoomCluster{}
		return c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "c2"}, cl) == nil && cl.Status.Phase == v1.PhaseReady
	}, 30*time.Second, 100*time.Millisecond)
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r5", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c2", Backup: "b1", SourceCluster: "c1", Mode: v1.RestoreLoad,
			Replication: map[string]int32{"east": 3}}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r5", v1.BackupSucceeded, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	ag.mu.Lock()
	var loaded []string
	for _, n := range ag.nodes {
		loaded = append(loaded, n.loaded...)
	}
	ag.mu.Unlock()
	require.Len(t, loaded, 2, "each of the backup's nodes loaded once: %v", loaded)
	for _, l := range loaded {
		require.True(t, strings.HasPrefix(l, "ks.t1:data of "), l)
	}
	require.Equal(t, []string{"ks.t1", "ks.t1", "ks.t1"}, f.Truncated(), "c2's table was truncated first")
	created = f.CreatedSchemas()
	require.Len(t, created, 3, "c2's schema was created from c1's backup")
	require.Equal(t, map[string]int32{"east": 3}, created[2].Replication)
	// With the schema as it is, none is created.
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r7", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c2", Backup: "b1", SourceCluster: "c1", Mode: v1.RestoreLoad, Schema: v1.SchemaExisting}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r7", v1.BackupSucceeded, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	require.Len(t, f.CreatedSchemas(), 3)
	// A schema the cluster cannot have fails the restore, before truncating.
	f.SetCreateSchemaError(&dc.SchemaError{Msg: "keyspace ks replicates to data center dc1, which the cluster does not have"})
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r8", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c2", Backup: "b1", SourceCluster: "c1", Mode: v1.RestoreLoad}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r8", v1.BackupFailed, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	r8 := &v1.CassandraRoomRestore{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "r8"}, r8))
	require.Contains(t, r8.Status.Message, "replicates to data center dc1")
	require.Len(t, f.Truncated(), 4, "r7 truncated, r8 did not")
	f.SetCreateSchemaError(nil)

	// A file of the backup is missing: the restore fails while
	// downloading, before anything is truncated.
	var m catalog.Manifest
	require.NoError(t, catalog.GetJSON(ctx, store, catalog.ManifestKey("c1", "b1", "dc1", "c1-dc1-rack1-0"), &m))
	key := catalog.DataKey("c1", m.Tables[0].Files[0].SHA256)
	rc, err := store.Get(ctx, key)
	require.NoError(t, err)
	data, err := io.ReadAll(rc)
	require.NoError(t, err)
	rc.Close()
	require.NoError(t, store.Delete(ctx, key))
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r9", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c1", Backup: "b1"}}))
	waitPhase(t, c, &v1.CassandraRoomRestore{}, ns, "r9", v1.BackupFailed, func(o client.Object) v1.BackupPhase { return o.(*v1.CassandraRoomRestore).Status.Phase })
	require.Len(t, f.Truncated(), 4, "nothing truncated")
	require.NoError(t, store.Put(ctx, key, bytes.NewReader(data), int64(len(data))))
	// Importing another cluster's backup is refused by the API server.
	err = c.Create(ctx, &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: "r6", Namespace: ns},
		Spec: v1.CassandraRoomRestoreSpec{Cluster: "c2", Backup: "b1", SourceCluster: "c1"}})
	require.True(t, apierrors.IsInvalid(err), "%v", err)

	// A schedule keeping one backup.
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomBackupSchedule{ObjectMeta: metav1.ObjectMeta{Name: "every", Namespace: ns},
		Spec: v1.CassandraRoomBackupScheduleSpec{Cluster: "c1", Schedule: "@every 2s", Keep: 1}}))
	var scheduled []string
	require.Eventually(t, func() bool {
		list := &v1.CassandraRoomBackupList{}
		if c.List(ctx, list, client.InNamespace(ns), client.MatchingLabels{backup.LabelSchedule: "every"}) != nil {
			return false
		}
		for _, x := range list.Items {
			if !contains(scheduled, x.Name) {
				scheduled = append(scheduled, x.Name)
			}
		}
		live := 0
		for _, x := range list.Items {
			if x.DeletionTimestamp.IsZero() {
				live++
			}
		}
		return len(scheduled) >= 3 && live <= 2
	}, 40*time.Second, 200*time.Millisecond, "scheduled: %v", &scheduled)
	// The deleted ones are gone from the store too.
	require.Eventually(t, func() bool {
		backups, err := catalog.Backups(ctx, store, "c1")
		return err == nil && len(backups) <= 3
	}, 20*time.Second, 200*time.Millisecond)
	backups, _ := catalog.Backups(ctx, store, "c1")
	require.Contains(t, backups, "b1", "backups not of the schedule are kept")

	// A schedule changed runs on its new schedule, not at the old one's
	// next time.
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomBackupSchedule{ObjectMeta: metav1.ObjectMeta{Name: "rare", Namespace: ns},
		Spec: v1.CassandraRoomBackupScheduleSpec{Cluster: "c1", Schedule: "@yearly", Keep: 1}}))
	require.Eventually(t, func() bool {
		s := &v1.CassandraRoomBackupSchedule{}
		return c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "rare"}, s) == nil && s.Status.NextRunAt != nil
	}, 10*time.Second, 100*time.Millisecond)
	rare := &v1.CassandraRoomBackupSchedule{}
	require.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "rare"}, rare))
	rare.Spec.Schedule = "@every 1s"
	require.NoError(t, c.Update(ctx, rare))
	require.Eventually(t, func() bool {
		s := &v1.CassandraRoomBackupSchedule{}
		return c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "rare"}, s) == nil && s.Status.LastBackup != ""
	}, 20*time.Second, 100*time.Millisecond)
	fmt.Println("backups in the store:", backups)
}

func contains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

func waitPhase(t *testing.T, c client.Client, obj client.Object, ns, name string, want v1.BackupPhase, phase func(client.Object) v1.BackupPhase) {
	t.Helper()
	ok := assert.Eventually(t, func() bool {
		if c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, obj) != nil {
			return false
		}
		return phase(obj) == want
	}, 30*time.Second, 100*time.Millisecond)
	if !ok {
		b, _ := json.Marshal(obj)
		parts := &v1.DatacenterBackupList{}
		_ = c.List(context.Background(), parts)
		p, _ := json.Marshal(parts.Items)
		t.Fatalf("%s: %s\nparts: %s", name, b, p)
	}
}
