package dc_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	"github.com/pbonard/cassandra-room/internal/operator/mgmt"
	"github.com/pbonard/cassandra-room/internal/operator/repair"
	"github.com/pbonard/cassandra-room/internal/operator/testenv"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

// lastString prints *s when a failed wait reports it.
type lastString struct{ s *string }

func (l lastString) String() string { return *l.s }

func lastOf(s *string) lastString { return lastString{s} }

func condition(d *v1.CassandraRoomDatacenter, typ string) *metav1.Condition {
	return meta.FindStatusCondition(d.Status.Conditions, typ)
}

// TestReplicationAndRebuild: a data center's replication is applied to the
// keyspaces once it is ready, the data of those whose factor grew is
// streamed to it by a one-off repair, and a scale-down below a keyspace's
// factor waits until the factor is lowered.
func TestReplicationAndRebuild(t *testing.T) {
	env, s := testenv.StartEnv(t)
	f := testenv.NewFakeCluster()
	c := testenv.StartManager(t, env, s, f, func(mgr ctrl.Manager) error {
		return (&repair.Reconciler{Client: mgr.GetClient(), Scheme: s, Recorder: mgr.GetEventRecorderFor("repair"),
			Mgmt: func(context.Context, *v1.CassandraRoomDatacenter) (mgmt.Client, error) { return f, nil }}).SetupWithManager(mgr)
	})
	ctx := context.Background()
	ns := "replication"
	testenv.Namespace(t, c, ns)
	// A cluster with data in "west"; "east" is added.
	f.SetKeyspace("app", map[string]string{"class": nts, "west": "3"})
	f.SetKeyspace("events", map[string]string{"class": nts, "west": "3", "east": "1"})
	f.SetKeyspace("legacy", map[string]string{"class": "org.apache.cassandra.locator.SimpleStrategy", "replication_factor": "1"})
	// The ring takes a while to reflect an alteration: the rebuild,
	// requested before, must wait for it rather than finish empty.
	f.SetRingLag(2 * time.Second)
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomDatacenter{ObjectMeta: metav1.ObjectMeta{Name: "east", Namespace: ns},
		Spec: v1.CassandraRoomDatacenterSpec{ClusterName: "c1", Image: "x", Size: 3,
			Replication: map[string]int32{"*": 3, "events": 2}}}))

	var last string
	require.Eventually(t, func() bool {
		d := get(t, c, ns, "east", &v1.CassandraRoomDatacenter{})
		cond := condition(d, v1.ConditionReplicated)
		rs := &v1.RepairSchedule{}
		_ = c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "c1-east-rebuild"}, rs)
		last = fmt.Sprintf("phase=%s replication=%v rebuild=%+v cond=%+v repair=%+v current=%+v spec=%v", d.Status.Phase, d.Status.Replication, d.Status.Rebuild, cond, rs.Status, rs.Status.Current, rs.Spec.Keyspaces)
		return cond != nil && cond.Status == metav1.ConditionTrue && d.Status.Rebuild == nil
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))
	require.Equal(t, map[string]string{"class": nts, "west": "3", "east": "3"}, f.Keyspace("app"))
	require.Equal(t, map[string]string{"class": nts, "west": "3", "east": "2"}, f.Keyspace("events"))
	d := get(t, c, ns, "east", &v1.CassandraRoomDatacenter{})
	require.Equal(t, map[string]int32{"app": 3, "events": 2}, d.Status.Replication)
	// The data was streamed: a repair of both keyspaces, from this data
	// center; the one-off schedule is gone.
	repaired := map[string]bool{}
	for _, r := range f.RepairsDone() {
		repaired[r.Keyspace] = true
	}
	require.Equal(t, map[string]bool{"app": true, "events": true}, repaired)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "c1-east-rebuild"}, &v1.RepairSchedule{})))
	require.Len(t, f.Altered(), 2)

	// A keyspace created later is altered too, and streamed (at the next
	// resync, every 30s: here at once).
	f.SetKeyspace("late", map[string]string{"class": nts, "west": "1"})
	update(t, c, ns, "east", func(d *v1.CassandraRoomDatacenter) { metav1.SetMetaDataAnnotation(&d.ObjectMeta, "poke", "1") })
	require.Eventually(t, func() bool {
		d := get(t, c, ns, "east", &v1.CassandraRoomDatacenter{})
		cond := condition(d, v1.ConditionReplicated)
		last = fmt.Sprintf("late=%v rebuild=%+v cond=%+v", f.Keyspace("late"), d.Status.Rebuild, cond)
		return f.Keyspace("late")["east"] == "3" && d.Status.Rebuild == nil && cond.Status == metav1.ConditionTrue
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))

	// A keyspace waiting to be streamed whose factor here goes back to 0
	// leaves the rebuild, which streams the others.
	f.SetRingLag(4 * time.Second)
	f.SetKeyspace("late2", map[string]string{"class": nts, "west": "1"})
	f.SetKeyspace("late3", map[string]string{"class": nts, "west": "1"})
	update(t, c, ns, "east", func(d *v1.CassandraRoomDatacenter) { metav1.SetMetaDataAnnotation(&d.ObjectMeta, "poke", "2") })
	require.Eventually(t, func() bool {
		rs := &v1.RepairSchedule{}
		if c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "c1-east-rebuild"}, rs) != nil {
			return false
		}
		last = fmt.Sprintf("rebuild=%v current=%+v", rs.Spec.Keyspaces, rs.Status.Current)
		return slices.Equal(rs.Spec.Keyspaces, []string{"late2", "late3"}) && rs.Status.Current == nil
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))
	f.SetRingLag(0)
	update(t, c, ns, "east", func(d *v1.CassandraRoomDatacenter) {
		d.Spec.Replication = map[string]int32{"*": 3, "events": 2, "late2": 0}
	})
	require.Eventually(t, func() bool {
		d := get(t, c, ns, "east", &v1.CassandraRoomDatacenter{})
		cond := condition(d, v1.ConditionReplicated)
		last = fmt.Sprintf("late2=%v rebuild=%+v cond=%+v", f.Keyspace("late2"), d.Status.Rebuild, cond)
		return d.Status.Rebuild == nil && cond != nil && cond.Status == metav1.ConditionTrue
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))
	streamed := map[string]bool{}
	for _, r := range f.RepairsDone() {
		streamed[r.Keyspace] = true
	}
	require.True(t, streamed["late3"], "late3 streamed")
	require.False(t, streamed["late2"], "late2 no longer replicates here")

	// Scaling down to 2 nodes would leave fewer than 3 replicas: blocked.
	update(t, c, ns, "east", func(d *v1.CassandraRoomDatacenter) { d.Spec.Size = 2 })
	require.Eventually(t, func() bool {
		d := get(t, c, ns, "east", &v1.CassandraRoomDatacenter{})
		cond := condition(d, v1.ConditionBlocked)
		last = fmt.Sprintf("%+v", cond)
		return cond != nil && cond.Status == metav1.ConditionTrue
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))
	time.Sleep(500 * time.Millisecond)
	require.Equal(t, int32(3), get(t, c, ns, "east", &v1.CassandraRoomDatacenter{}).Status.ReadyNodes, "no node left")
	// Lowering the replication lets it go on.
	update(t, c, ns, "east", func(d *v1.CassandraRoomDatacenter) { d.Spec.Replication = map[string]int32{"*": 2} })
	require.Eventually(t, func() bool {
		d := get(t, c, ns, "east", &v1.CassandraRoomDatacenter{})
		last = fmt.Sprintf("phase=%s ready=%d replication=%v conds=%+v", d.Status.Phase, d.Status.ReadyNodes, d.Status.Replication, d.Status.Conditions)
		return d.Status.Phase == v1.PhaseReady && d.Status.ReadyNodes == 2 && condition(d, v1.ConditionBlocked) == nil
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))
	require.Equal(t, "2", f.Keyspace("app")["east"])
	require.Equal(t, "2", f.Keyspace("late")["east"])
}

// TestVolumeExpansion: growing storage.size expands the volumes and
// recreates the StatefulSets without restarting the pods; a storage class
// that cannot expand is reported; a smaller size is refused.
func TestVolumeExpansion(t *testing.T) {
	env, s := testenv.StartEnv(t)
	f := testenv.NewFakeCluster()
	c := testenv.StartManager(t, env, s, f)
	ctx := context.Background()
	ns := "volumes"
	testenv.Namespace(t, c, ns)
	yes, no := true, false
	require.NoError(t, c.Create(ctx, &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "expandable"},
		Provisioner: "example.com/disk", AllowVolumeExpansion: &yes}))
	require.NoError(t, c.Create(ctx, &storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "fixed"},
		Provisioner: "example.com/disk", AllowVolumeExpansion: &no}))
	size := resource.MustParse("1Gi")
	for _, class := range []string{"expandable", "fixed"} {
		class := class
		require.NoError(t, c.Create(ctx, &v1.CassandraRoomDatacenter{ObjectMeta: metav1.ObjectMeta{Name: class, Namespace: ns},
			Spec: v1.CassandraRoomDatacenterSpec{ClusterName: class, Image: "x", Size: 3, Racks: []v1.Rack{{Name: "r1"}, {Name: "r2"}},
				Storage: v1.StorageSpec{StorageClassName: &class, Size: &size}}}))
	}
	for _, name := range []string{"expandable", "fixed"} {
		require.Eventually(t, func() bool {
			d := get(t, c, ns, name, &v1.CassandraRoomDatacenter{})
			return d.Status.Phase == v1.PhaseReady && d.Status.ReadyNodes == 3
		}, 30*time.Second, 50*time.Millisecond)
	}
	uid := get(t, c, ns, "expandable-expandable-r1-0", &corev1.Pod{}).UID
	sts := get(t, c, ns, "expandable-expandable-r1", &appsv1.StatefulSet{}).UID

	bigger := resource.MustParse("2Gi")
	for _, name := range []string{"expandable", "fixed"} {
		update(t, c, ns, name, func(d *v1.CassandraRoomDatacenter) { d.Spec.Storage.Size = &bigger })
	}
	var last string
	require.Eventually(t, func() bool {
		d := get(t, c, ns, "expandable", &v1.CassandraRoomDatacenter{})
		cond := condition(d, v1.ConditionVolumesExpanded)
		last = fmt.Sprintf("phase=%s cond=%+v", d.Status.Phase, cond)
		if cond == nil || cond.Status != metav1.ConditionTrue || d.Status.Phase != v1.PhaseReady {
			return false
		}
		for _, sts := range []string{"expandable-expandable-r1", "expandable-expandable-r2"} {
			s := &appsv1.StatefulSet{}
			if c.Get(ctx, types.NamespacedName{Namespace: ns, Name: sts}, s) != nil {
				return false
			}
			q := s.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage]
			if q.Cmp(bigger) != 0 {
				return false
			}
		}
		return true
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))
	for _, pod := range []string{"expandable-expandable-r1-0", "expandable-expandable-r1-1", "expandable-expandable-r2-0"} {
		pvc := get(t, c, ns, "data-"+pod, &corev1.PersistentVolumeClaim{})
		q := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		require.Zero(t, q.Cmp(bigger), pod)
	}
	require.Equal(t, uid, get(t, c, ns, "expandable-expandable-r1-0", &corev1.Pod{}).UID, "the pods keep running")
	require.NotEqual(t, sts, get(t, c, ns, "expandable-expandable-r1", &appsv1.StatefulSet{}).UID, "the StatefulSet was recreated")

	// The other class cannot expand: reported, nothing changed.
	require.Eventually(t, func() bool {
		cond := condition(get(t, c, ns, "fixed", &v1.CassandraRoomDatacenter{}), v1.ConditionVolumesExpanded)
		last = fmt.Sprintf("%+v", cond)
		return cond != nil && cond.Reason == "CannotExpand"
	}, 30*time.Second, 50*time.Millisecond, "last: %s", lastOf(&last))
	q := get(t, c, ns, "data-fixed-fixed-r1-0", &corev1.PersistentVolumeClaim{}).Spec.Resources.Requests[corev1.ResourceStorage]
	require.Zero(t, q.Cmp(size))

	// Shrinking is refused by the API server.
	d := get(t, c, ns, "expandable", &v1.CassandraRoomDatacenter{})
	d.Spec.Storage.Size = &size
	err := c.Update(ctx, d)
	require.True(t, apierrors.IsInvalid(err), "%v", err)
	require.Contains(t, err.Error(), "storage size cannot shrink")
}

// TestServices: reconciling Services keeps what the API server and other
// controllers set on them (node ports, cloud annotations), changes only
// the annotations the data center asks for, and removes the load
// balancers of nodes gone.
func TestServices(t *testing.T) {
	env, s := testenv.StartEnv(t)
	f := testenv.NewFakeCluster()
	c := testenv.StartManager(t, env, s, f)
	ctx := context.Background()
	ns := "services"
	testenv.Namespace(t, c, ns)
	require.NoError(t, c.Create(ctx, &v1.CassandraRoomDatacenter{ObjectMeta: metav1.ObjectMeta{Name: "dc1", Namespace: ns},
		Spec: v1.CassandraRoomDatacenterSpec{ClusterName: "c1", Image: "x", Size: 2,
			Networking: v1.NetworkingSpec{Mode: v1.NetworkingLoadBalancer, LoadBalancerAnnotations: map[string]string{"a": "1"}}}}))
	require.Eventually(t, func() bool {
		d := get(t, c, ns, "dc1", &v1.CassandraRoomDatacenter{})
		return d.Status.Phase == v1.PhaseReady && d.Status.ReadyNodes == 2
	}, 30*time.Second, 50*time.Millisecond)
	lb := get(t, c, ns, "c1-dc1-rack1-1-lb", &corev1.Service{})
	require.NotZero(t, lb.Spec.Ports[0].NodePort, "allocated by the API server")
	require.Equal(t, "1", lb.Annotations["a"])
	// A cloud controller's annotation.
	lb.Annotations["cloud"] = "x"
	require.NoError(t, c.Update(ctx, lb))
	lb = get(t, c, ns, "c1-dc1-rack1-1-lb", &corev1.Service{})
	clientSvc := get(t, c, ns, "c1-dc1-service", &corev1.Service{})

	// Reconciles change nothing.
	for i := range 3 {
		update(t, c, ns, "dc1", func(d *v1.CassandraRoomDatacenter) {
			if d.Annotations == nil {
				d.Annotations = map[string]string{}
			}
			d.Annotations["poke"] = fmt.Sprint(i)
		})
		time.Sleep(500 * time.Millisecond)
	}
	require.Equal(t, lb.ResourceVersion, get(t, c, ns, "c1-dc1-rack1-1-lb", &corev1.Service{}).ResourceVersion)
	require.Equal(t, clientSvc.ResourceVersion, get(t, c, ns, "c1-dc1-service", &corev1.Service{}).ResourceVersion)

	// The data center's annotations change; the cloud's stays.
	update(t, c, ns, "dc1", func(d *v1.CassandraRoomDatacenter) {
		d.Spec.Networking.LoadBalancerAnnotations = map[string]string{"b": "2"}
	})
	require.Eventually(t, func() bool {
		a := get(t, c, ns, "c1-dc1-rack1-1-lb", &corev1.Service{}).Annotations
		_, hasA := a["a"]
		return a["b"] == "2" && !hasA && a["cloud"] == "x"
	}, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, lb.Spec.Ports[0].NodePort, get(t, c, ns, "c1-dc1-rack1-1-lb", &corev1.Service{}).Spec.Ports[0].NodePort)

	// Scaled down: the node's load balancer goes with it.
	update(t, c, ns, "dc1", func(d *v1.CassandraRoomDatacenter) { d.Spec.Size = 1 })
	require.Eventually(t, func() bool {
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "c1-dc1-rack1-1-lb"}, &corev1.Service{})
		return apierrors.IsNotFound(err)
	}, 30*time.Second, 50*time.Millisecond)
	get(t, c, ns, "c1-dc1-rack1-0-lb", &corev1.Service{})

	// Another networking mode: the load balancers go once rolled out.
	update(t, c, ns, "dc1", func(d *v1.CassandraRoomDatacenter) { d.Spec.Networking.Mode = v1.NetworkingPodIP })
	require.Eventually(t, func() bool {
		err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: "c1-dc1-rack1-0-lb"}, &corev1.Service{})
		return apierrors.IsNotFound(err)
	}, 30*time.Second, 50*time.Millisecond)
}
