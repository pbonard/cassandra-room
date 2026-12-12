package cluster_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/pbonard/cassandra-room/internal/operator/cluster"
	"github.com/pbonard/cassandra-room/internal/operator/mgmt"
	"github.com/pbonard/cassandra-room/internal/operator/remote"
	"github.com/pbonard/cassandra-room/internal/operator/repair"
	"github.com/pbonard/cassandra-room/internal/operator/testenv"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

const nts = "org.apache.cassandra.locator.NetworkTopologyStrategy"

// TestAddAndRemoveDatacenterWithData: a data center added to a cluster
// with data gets its replication and the data; one removed while
// keyspaces replicate to it stays until they no longer do; a change its
// data center refuses is reported on the cluster.
func TestAddAndRemoveDatacenterWithData(t *testing.T) {
	env, s := testenv.StartEnv(t)
	f := testenv.NewFakeCluster()
	c := testenv.StartManager(t, env, s, f, func(mgr ctrl.Manager) error {
		cr := &cluster.Reconciler{Client: mgr.GetClient(), Scheme: s, Recorder: mgr.GetEventRecorderFor("cluster"),
			Remote: &remote.Clients{Local: mgr.GetClient(), Scheme: s, Namespace: "data"}}
		if err := cr.SetupWithManager(mgr); err != nil {
			return err
		}
		return (&repair.Reconciler{Client: mgr.GetClient(), Scheme: s, Recorder: mgr.GetEventRecorderFor("repair"),
			Mgmt: func(context.Context, *v1.CassandraRoomDatacenter) (mgmt.Client, error) { return f, nil }}).SetupWithManager(mgr)
	})
	ctx := context.Background()
	testenv.Namespace(t, c, "data")
	f.SetKeyspace("app", map[string]string{"class": nts, "west": "1"})
	size := resource.MustParse("1Gi")
	cl := &v1.CassandraRoomCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: "data"}, Spec: v1.CassandraRoomClusterSpec{
		Image: "x",
		Datacenters: []v1.DatacenterTemplate{
			{Name: "west", Size: 1, Storage: v1.StorageSpec{Size: &size}},
			{Name: "east", Size: 2, Replication: map[string]int32{"app": 2}},
		},
	}}
	require.NoError(t, c.Create(ctx, cl))
	getCluster := func() *v1.CassandraRoomCluster {
		x := &v1.CassandraRoomCluster{}
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(cl), x))
		return x
	}
	changeCluster := func(fn func(*v1.CassandraRoomCluster)) {
		require.Eventually(t, func() bool {
			x := &v1.CassandraRoomCluster{}
			if c.Get(ctx, client.ObjectKeyFromObject(cl), x) != nil {
				return false
			}
			fn(x)
			return c.Update(ctx, x) == nil
		}, 5*time.Second, 50*time.Millisecond)
	}
	var last string
	require.Eventually(t, func() bool {
		x := getCluster()
		last = fmt.Sprintf("%+v", x.Status)
		return x.Status.Phase == v1.PhaseReady && len(x.Status.Datacenters) == 2 &&
			x.Status.Datacenters[1].Replication["app"] == 2 && x.Status.Datacenters[1].Rebuilding == nil
	}, 60*time.Second, 100*time.Millisecond, "last: %s", stringer{&last})
	require.Equal(t, map[string]string{"class": nts, "west": "1", "east": "2"}, f.Keyspace("app"))
	require.NotEmpty(t, f.RepairsDone(), "the data was streamed to east")

	// A smaller volume: the data center refuses it, the cluster says so.
	smaller := resource.MustParse("512Mi")
	changeCluster(func(x *v1.CassandraRoomCluster) { x.Spec.Datacenters[0].Storage.Size = &smaller })
	require.Eventually(t, func() bool {
		cond := meta.FindStatusCondition(getCluster().Status.Conditions, v1.ConditionBlocked)
		last = fmt.Sprintf("%+v", cond)
		return cond != nil && cond.Status == metav1.ConditionTrue
	}, 30*time.Second, 100*time.Millisecond, "last: %s", stringer{&last})
	require.Contains(t, last, "storage size cannot shrink")
	changeCluster(func(x *v1.CassandraRoomCluster) { x.Spec.Datacenters[0].Storage.Size = &size })
	require.Eventually(t, func() bool {
		return meta.FindStatusCondition(getCluster().Status.Conditions, v1.ConditionBlocked) == nil
	}, 30*time.Second, 100*time.Millisecond)

	// Removing east while app replicates to it: blocked, nothing removed.
	changeCluster(func(x *v1.CassandraRoomCluster) { x.Spec.Datacenters = x.Spec.Datacenters[:1] })
	eastKey := types.NamespacedName{Namespace: "data", Name: "c1-east"}
	require.Eventually(t, func() bool {
		x := getCluster()
		cond := meta.FindStatusCondition(x.Status.Conditions, v1.ConditionBlocked)
		last = fmt.Sprintf("%+v", x.Status)
		return cond != nil && len(x.Status.Datacenters) == 2
	}, 30*time.Second, 100*time.Millisecond, "last: %s", stringer{&last})
	time.Sleep(time.Second)
	east := &v1.CassandraRoomDatacenter{}
	require.NoError(t, c.Get(ctx, eastKey, east))
	require.Equal(t, int32(2), east.Spec.Size, "not decommissioned")
	require.Nil(t, east.Spec.Replication, "no longer asks for replicas")
	require.Contains(t, meta.FindStatusCondition(getCluster().Status.Conditions, v1.ConditionBlocked).Message, "keyspaces app still replicate")
	require.Equal(t, "2", f.Keyspace("app")["east"], "its replication is left as it is")

	// Once app no longer replicates to east (altered by hand), it goes.
	f.SetKeyspace("app", map[string]string{"class": nts, "west": "1"})
	require.NoError(t, c.Get(ctx, eastKey, east))
	east.Annotations["poke"] = "1" // the next resync, at once
	require.NoError(t, c.Update(ctx, east))
	require.Eventually(t, func() bool {
		x := getCluster()
		e := &v1.CassandraRoomDatacenter{}
		_ = c.Get(ctx, eastKey, e)
		last = fmt.Sprintf("%+v east spec size=%d status=%+v", x.Status, e.Spec.Size, e.Status)
		return apierrors.IsNotFound(c.Get(ctx, eastKey, &v1.CassandraRoomDatacenter{})) && len(x.Status.Datacenters) == 1 &&
			meta.FindStatusCondition(x.Status.Conditions, v1.ConditionBlocked) == nil
	}, 60*time.Second, 100*time.Millisecond, "last: %s", stringer{&last})
}

type stringer struct{ s *string }

func (s stringer) String() string { return *s.s }
