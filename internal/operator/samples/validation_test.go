package samples

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/pbonard/cassandra-room/internal/operator/testenv"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

// TestValidation: the CRDs' validation rules refuse the changes the
// operator cannot make (k8ssandra's webhooks), with no webhook server.
func TestValidation(t *testing.T) {
	env, s := testenv.StartEnv(t)
	c, err := client.New(env.Config, client.Options{Scheme: s})
	require.NoError(t, err)
	ctx := context.Background()
	refused := func(err error, msg string) {
		t.Helper()
		require.Error(t, err)
		require.True(t, apierrors.IsInvalid(err), "%v", err)
		require.Contains(t, err.Error(), msg)
	}
	gi := func(s string) *resource.Quantity { q := resource.MustParse(s); return &q }
	class, other := "fast", "slow"

	// Data centers.
	dc := &v1.CassandraRoomDatacenter{ObjectMeta: metav1.ObjectMeta{Name: "dc1", Namespace: "default"}, Spec: v1.CassandraRoomDatacenterSpec{
		ClusterName: "c1", Image: "x", Size: 3, Racks: []v1.Rack{{Name: "a"}, {Name: "b"}},
		Storage: v1.StorageSpec{StorageClassName: &class, Size: gi("10Gi")}}}
	tooSmall := dc.DeepCopy()
	tooSmall.Name, tooSmall.Spec.Size = "dc0", 1
	refused(c.Create(ctx, tooSmall), "size must be at least the number of racks")
	require.NoError(t, c.Create(ctx, dc))
	change := func(fn func(*v1.CassandraRoomDatacenter)) error {
		x := &v1.CassandraRoomDatacenter{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(dc), x))
		fn(x)
		return c.Update(ctx, x)
	}
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.ClusterName = "c2" }), "clusterName cannot be changed")
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.DatacenterName = "other" }), "datacenterName cannot be changed")
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.Storage.StorageClassName = &other }), "storageClassName cannot be changed")
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.Storage.StorageClassName = nil }), "storageClassName cannot be changed")
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.Storage.Size = gi("5Gi") }), "storage size cannot shrink")
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.Storage.Size = nil }), "storage size cannot shrink")
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.Racks = []v1.Rack{{Name: "a"}} }), "racks can be added, not removed")
	refused(change(func(x *v1.CassandraRoomDatacenter) { x.Spec.Racks[1].Name = "c" }), "racks can be added, not removed")
	// Allowed: growing, adding a rack, scaling to zero.
	require.NoError(t, change(func(x *v1.CassandraRoomDatacenter) {
		x.Spec.Storage.Size = gi("20Gi")
		x.Spec.Racks = append(x.Spec.Racks, v1.Rack{Name: "c"})
	}))
	require.NoError(t, change(func(x *v1.CassandraRoomDatacenter) { x.Spec.Size = 0 }))
	// The default rack is rack1: it stays when racks are given.
	single := &v1.CassandraRoomDatacenter{ObjectMeta: metav1.ObjectMeta{Name: "single", Namespace: "default"},
		Spec: v1.CassandraRoomDatacenterSpec{ClusterName: "c1", Image: "x", Size: 2}}
	require.NoError(t, c.Create(ctx, single))
	single.Spec.Racks = []v1.Rack{{Name: "rack2"}}
	refused(c.Update(ctx, single), "racks can be added, not removed")
	single.Spec.Racks = []v1.Rack{{Name: "rack1"}, {Name: "rack2"}}
	require.NoError(t, c.Update(ctx, single))

	// Clusters: data centers by name, their placement fixed.
	cl := &v1.CassandraRoomCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: "default"}, Spec: v1.CassandraRoomClusterSpec{
		Image: "x", Datacenters: []v1.DatacenterTemplate{{Name: "west", Size: 3}, {Name: "east", K8sContext: "east", Size: 3}}}}
	dup := cl.DeepCopy()
	dup.Name, dup.Spec.Datacenters[1].Name = "dup", "west"
	refused(c.Create(ctx, dup), "Duplicate value")
	require.NoError(t, c.Create(ctx, cl))
	changeCluster := func(fn func(*v1.CassandraRoomCluster)) error {
		x := &v1.CassandraRoomCluster{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cl), x))
		fn(x)
		return c.Update(ctx, x)
	}
	refused(changeCluster(func(x *v1.CassandraRoomCluster) { x.Spec.Datacenters[1].K8sContext = "" }), "k8sContext cannot be changed")
	refused(changeCluster(func(x *v1.CassandraRoomCluster) { x.Spec.Datacenters[0].Namespace = "elsewhere" }), "namespace cannot be changed")
	refused(changeCluster(func(x *v1.CassandraRoomCluster) { x.Spec.Datacenters[0].Racks = []v1.Rack{{Name: "a"}} }), "racks can be added, not removed")
	refused(changeCluster(func(x *v1.CassandraRoomCluster) {
		x.Spec.Datacenters[0].Racks = []v1.Rack{{Name: "rack1"}, {Name: "b"}, {Name: "c"}, {Name: "d"}}
	}), "size must be at least the number of racks")
	// Allowed: reordering, removing and adding data centers.
	require.NoError(t, changeCluster(func(x *v1.CassandraRoomCluster) {
		x.Spec.Datacenters = []v1.DatacenterTemplate{x.Spec.Datacenters[1], x.Spec.Datacenters[0], {Name: "north", Size: 1}}
	}))
	require.NoError(t, changeCluster(func(x *v1.CassandraRoomCluster) { x.Spec.Datacenters = x.Spec.Datacenters[1:] }))

	// Restores.
	pit := metav1.NewTime(time.Now())
	restore := func(name string, spec v1.CassandraRoomRestoreSpec) *v1.CassandraRoomRestore {
		spec.Cluster, spec.Backup = "c1", "b1"
		return &v1.CassandraRoomRestore{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}, Spec: spec}
	}
	refused(c.Create(ctx, restore("r1", v1.CassandraRoomRestoreSpec{Mode: v1.RestoreLoad, PointInTime: &pit})), "pointInTime needs mode Import")
	refused(c.Create(ctx, restore("r2", v1.CassandraRoomRestoreSpec{SourceCluster: "old"})), "sourceCluster needs mode Load")
	refused(c.Create(ctx, restore("r3", v1.CassandraRoomRestoreSpec{Mode: v1.RestoreImport, SourceCluster: "old"})), "sourceCluster needs mode Load")
	require.NoError(t, c.Create(ctx, restore("r4", v1.CassandraRoomRestoreSpec{PointInTime: &pit})))
	require.NoError(t, c.Create(ctx, restore("r5", v1.CassandraRoomRestoreSpec{Mode: v1.RestoreLoad, SourceCluster: "old"})))
	r := &v1.CassandraRoomRestore{}
	require.NoError(t, c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "r4"}, r))
	r.Spec.Keyspaces = []string{"ks"}
	refused(c.Update(ctx, r), "a restore cannot be changed")
	dr := &v1.DatacenterRestore{ObjectMeta: metav1.ObjectMeta{Name: "dr1", Namespace: "default"},
		Spec: v1.DatacenterRestoreSpec{Datacenter: "dc1", Backup: "b1", Load: true, PointInTime: &pit}}
	refused(c.Create(ctx, dr), "pointInTime cannot be used with load")

	// Backups.
	b := &v1.CassandraRoomBackup{ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: "default"}, Spec: v1.CassandraRoomBackupSpec{Cluster: "c1"}}
	require.NoError(t, c.Create(ctx, b))
	b.Spec.Keyspaces = []string{"ks"}
	refused(c.Update(ctx, b), "a backup cannot be changed")
}
