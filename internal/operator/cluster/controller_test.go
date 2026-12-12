package cluster_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/pbonard/cassandra-room/internal/operator/cluster"
	"github.com/pbonard/cassandra-room/internal/operator/names"
	"github.com/pbonard/cassandra-room/internal/operator/remote"
	"github.com/pbonard/cassandra-room/internal/operator/testenv"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

func kubeconfig(t *testing.T, cfg *rest.Config) []byte {
	c := clientcmdapi.NewConfig()
	c.Clusters["remote"] = &clientcmdapi.Cluster{Server: cfg.Host, CertificateAuthorityData: cfg.CAData}
	c.AuthInfos["remote"] = &clientcmdapi.AuthInfo{ClientCertificateData: cfg.CertData, ClientKeyData: cfg.KeyData, Token: cfg.BearerToken}
	c.Contexts["remote"] = &clientcmdapi.Context{Cluster: "remote", AuthInfo: "remote"}
	c.CurrentContext = "remote"
	b, err := clientcmd.Write(*c)
	require.NoError(t, err)
	return b
}

// TestMultiClusterDatacenters: a cluster of two data centers in two
// Kubernetes clusters (two API servers), created in order, linked by
// seeds, with the metadata service spread over both.
func TestMultiClusterDatacenters(t *testing.T) {
	envA, s := testenv.StartEnv(t)
	envB, _ := testenv.StartEnv(t)
	f := testenv.NewFakeCluster() // one ring across both clusters
	var cr *cluster.Reconciler
	a := testenv.StartManager(t, envA, s, f, func(mgr ctrl.Manager) error {
		cr = &cluster.Reconciler{Client: mgr.GetClient(), Scheme: s, Recorder: mgr.GetEventRecorderFor("cluster"),
			Remote: &remote.Clients{Local: mgr.GetClient(), Scheme: s, Namespace: "control"}}
		return cr.SetupWithManager(mgr)
	})
	b := testenv.StartManager(t, envB, s, f)
	ctx := context.Background()
	testenv.Namespace(t, a, "control")
	testenv.Namespace(t, b, "east")
	require.NoError(t, a.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "east-kubeconfig", Namespace: "control"},
		Data: map[string][]byte{"kubeconfig": kubeconfig(t, envB.Config)}}))
	require.NoError(t, a.Create(ctx, &v1.ClientConfig{ObjectMeta: metav1.ObjectMeta{Name: "east", Namespace: "control"},
		Spec: v1.ClientConfigSpec{KubeConfigSecret: v1.SecretRef{SecretName: "east-kubeconfig"}}}))
	cl := &v1.CassandraRoomCluster{ObjectMeta: metav1.ObjectMeta{Name: "c1", Namespace: "control"}, Spec: v1.CassandraRoomClusterSpec{
		Image: "cassandra-room:test",
		Datacenters: []v1.DatacenterTemplate{
			{Name: "west", Size: 2},
			{Name: "east", K8sContext: "east", Namespace: "east", Size: 2, Racks: []v1.Rack{{Name: "r1"}, {Name: "r2"}}},
		},
		Repairs: []v1.RepairTemplate{{Name: "weekly", Spec: v1.RepairScheduleSettings{Keyspaces: []string{"ks"}}}},
	}}
	require.NoError(t, a.Create(ctx, cl))

	// The second data center waits for the first.
	west := types.NamespacedName{Namespace: "control", Name: "c1-west"}
	east := types.NamespacedName{Namespace: "east", Name: "c1-east"}
	require.Eventually(t, func() bool { return a.Get(ctx, west, &v1.CassandraRoomDatacenter{}) == nil }, 10*time.Second, 50*time.Millisecond)
	sawEastEarly := false
	require.Eventually(t, func() bool {
		dc := &v1.CassandraRoomDatacenter{}
		wr := a.Get(ctx, west, dc) == nil && dc.Status.Phase == v1.PhaseReady
		if !wr && b.Get(ctx, east, &v1.CassandraRoomDatacenter{}) == nil {
			sawEastEarly = true
		}
		return wr
	}, 30*time.Second, 50*time.Millisecond)
	require.False(t, sawEastEarly, "the second data center is created once the first is ready")

	// Ready: linked by seeds, metadata service across both.
	var last string
	require.Eventually(t, func() bool {
		c := &v1.CassandraRoomCluster{}
		if a.Get(ctx, client.ObjectKeyFromObject(cl), c) != nil {
			return false
		}
		last = fmt.Sprintf("%+v", c.Status)
		return c.Status.Phase == v1.PhaseReady && len(c.Status.CMSMembers) == 3
	}, 60*time.Second, 100*time.Millisecond, "cluster ready: %s", &last)
	w, e := &v1.CassandraRoomDatacenter{}, &v1.CassandraRoomDatacenter{}
	require.NoError(t, a.Get(ctx, west, w))
	require.NoError(t, b.Get(ctx, east, e))
	require.Equal(t, "west", w.DCName())
	require.Equal(t, e.Status.SeedAddresses, sorted(w.Spec.AdditionalSeeds), "west seeds through east")
	require.Equal(t, w.Status.SeedAddresses, sorted(e.Spec.AdditionalSeeds), "and east through west")
	require.Len(t, e.Status.SeedAddresses, 2, "one seed per rack")
	require.Len(t, w.Spec.CMSMembers, 3)
	require.Empty(t, e.Spec.CMSMembers, "one data center maintains the metadata service")
	require.Eventually(t, func() bool { return slices.Equal(f.CMS(), w.Spec.CMSMembers) }, 20*time.Second, 50*time.Millisecond)
	inEast := 0
	for _, m := range w.Spec.CMSMembers {
		if slices.Contains(e.Status.SeedAddresses, m) {
			inEast++
		}
	}
	require.Equal(t, 1, inEast, "spread: two in west, one in east")
	// The superuser secret was copied to the remote cluster.
	src, dst := &corev1.Secret{}, &corev1.Secret{}
	require.NoError(t, a.Get(ctx, types.NamespacedName{Namespace: "control", Name: "c1-superuser"}, src))
	require.NoError(t, b.Get(ctx, types.NamespacedName{Namespace: "east", Name: "c1-superuser"}, dst))
	require.Equal(t, src.Data, dst.Data)
	// The repair schedule runs from the first data center.
	rs := &v1.RepairSchedule{}
	require.NoError(t, a.Get(ctx, types.NamespacedName{Namespace: "control", Name: "c1-weekly"}, rs))
	require.Equal(t, "c1-west", rs.Spec.Datacenter)

	// Scaling a remote data center through the cluster.
	require.Eventually(t, func() bool {
		c := &v1.CassandraRoomCluster{}
		if a.Get(ctx, client.ObjectKeyFromObject(cl), c) != nil {
			return false
		}
		c.Spec.Datacenters[1].Size = 3
		return a.Update(ctx, c) == nil
	}, 5*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		dc := &v1.CassandraRoomDatacenter{}
		return b.Get(ctx, east, dc) == nil && dc.Spec.Size == 3 && dc.Status.ReadyNodes == 3 && dc.Status.Phase == v1.PhaseReady
	}, 30*time.Second, 100*time.Millisecond)

	// The cluster hears of remote changes through watches (it resyncs only
	// every few minutes), also after its kubeconfig was rotated.
	kc := &corev1.Secret{}
	require.NoError(t, a.Get(ctx, types.NamespacedName{Namespace: "control", Name: "east-kubeconfig"}, kc))
	kc.Labels = map[string]string{"rotated": "yes"}
	require.NoError(t, a.Update(ctx, kc))
	require.Eventually(t, func() bool {
		c := &v1.CassandraRoomCluster{}
		if a.Get(ctx, client.ObjectKeyFromObject(cl), c) != nil {
			return false
		}
		c.Spec.Datacenters[1].Size = 2
		return a.Update(ctx, c) == nil
	}, 5*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		c := &v1.CassandraRoomCluster{}
		if a.Get(ctx, client.ObjectKeyFromObject(cl), c) != nil || len(c.Status.Datacenters) != 2 {
			return false
		}
		d := c.Status.Datacenters[1]
		return d.Size == 2 && d.ReadyNodes == 2 && d.Phase == v1.PhaseReady && c.Status.Phase == v1.PhaseReady
	}, 30*time.Second, 100*time.Millisecond, "the cluster saw the remote data center shrink")

	// A repair template replaced: its schedule goes, the new one comes.
	require.Eventually(t, func() bool {
		c := &v1.CassandraRoomCluster{}
		if a.Get(ctx, client.ObjectKeyFromObject(cl), c) != nil {
			return false
		}
		c.Spec.Repairs = []v1.RepairTemplate{{Name: "daily", Spec: v1.RepairScheduleSettings{Schedule: "@daily"}}}
		return a.Update(ctx, c) == nil
	}, 5*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		gone := apierrors.IsNotFound(a.Get(ctx, types.NamespacedName{Namespace: "control", Name: "c1-weekly"}, &v1.RepairSchedule{}))
		return gone && a.Get(ctx, types.NamespacedName{Namespace: "control", Name: "c1-daily"}, &v1.RepairSchedule{}) == nil
	}, 10*time.Second, 50*time.Millisecond)
	// Another cluster's schedule of the same label is left alone.
	other := &v1.RepairSchedule{ObjectMeta: metav1.ObjectMeta{Name: "c1-mine", Namespace: "control",
		Labels: map[string]string{names.LabelCluster: "c1"}}, Spec: v1.RepairScheduleSpec{Datacenter: "c1-west"}}
	require.NoError(t, a.Create(ctx, other))

	// Removing the first data center: the next one takes the metadata
	// service and the repair schedules over; the old one gives both up,
	// then leaves.
	require.Eventually(t, func() bool {
		c := &v1.CassandraRoomCluster{}
		if a.Get(ctx, client.ObjectKeyFromObject(cl), c) != nil {
			return false
		}
		c.Spec.Datacenters = c.Spec.Datacenters[1:]
		return a.Update(ctx, c) == nil
	}, 5*time.Second, 50*time.Millisecond)
	moved, flapped := false, false
	require.Eventually(t, func() bool {
		c := &v1.CassandraRoomCluster{}
		_ = a.Get(ctx, client.ObjectKeyFromObject(cl), c)
		e := &v1.CassandraRoomDatacenter{}
		_ = b.Get(ctx, east, e)
		x := &v1.CassandraRoomDatacenter{}
		if a.Get(ctx, west, x) == nil && len(x.Spec.CMSMembers) > 0 && len(e.Spec.CMSMembers) > 0 {
			flapped = true // two data centers set the metadata service
		}
		if cms := f.CMS(); len(e.Spec.CMSMembers) > 0 && slices.Equal(cms, e.Spec.CMSMembers) {
			moved = true
		} else if moved && slices.Equal(cms, w.Spec.CMSMembers) {
			flapped = true
		}
		last = fmt.Sprintf("cluster=%+v east cms=%v cms=%v", c.Status, e.Spec.CMSMembers, f.CMS())
		return apierrors.IsNotFound(a.Get(ctx, west, &v1.CassandraRoomDatacenter{})) && len(c.Status.Datacenters) == 1 &&
			len(e.Spec.CMSMembers) > 0 && slices.Equal(f.CMS(), e.Spec.CMSMembers) && c.Status.Phase == v1.PhaseReady
	}, 60*time.Second, 100*time.Millisecond, "west removed: %s", &last)
	require.False(t, flapped, "the removed data center no longer sets the metadata service")
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(a.Get(ctx, types.NamespacedName{Namespace: "control", Name: "c1-daily"}, &v1.RepairSchedule{})) &&
			b.Get(ctx, types.NamespacedName{Namespace: "east", Name: "c1-daily"}, &v1.RepairSchedule{}) == nil
	}, 10*time.Second, 50*time.Millisecond, "the schedule moved beside east")
	require.NoError(t, b.Get(ctx, types.NamespacedName{Namespace: "east", Name: "c1-superuser"}, &corev1.Secret{}), "east still uses its copy")
	require.NoError(t, a.Get(ctx, types.NamespacedName{Namespace: "control", Name: "c1-superuser"}, &corev1.Secret{}), "the original stays")

	// Deleting the cluster deletes its data centers everywhere, its repair
	// schedules and the copies of its secrets.
	require.NoError(t, a.Delete(ctx, cl))
	require.Eventually(t, func() bool {
		return b.Get(ctx, east, &v1.CassandraRoomDatacenter{}) != nil &&
			a.Get(ctx, client.ObjectKeyFromObject(cl), &v1.CassandraRoomCluster{}) != nil
	}, 30*time.Second, 100*time.Millisecond)
	require.True(t, apierrors.IsNotFound(b.Get(ctx, types.NamespacedName{Namespace: "east", Name: "c1-daily"}, &v1.RepairSchedule{})))
	require.True(t, apierrors.IsNotFound(b.Get(ctx, types.NamespacedName{Namespace: "east", Name: "c1-superuser"}, &corev1.Secret{})))
	require.NoError(t, a.Get(ctx, client.ObjectKeyFromObject(other), &v1.RepairSchedule{}))
}

func sorted(s []string) []string {
	s = slices.Clone(s)
	slices.Sort(s)
	return s
}
