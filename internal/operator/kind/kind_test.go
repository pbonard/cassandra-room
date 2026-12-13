// Package kind is the end-to-end test of the operator and cassandra-room on
// a real Kubernetes cluster: kind, with both images built from this
// repository (operator/hack/kind/e2e.sh sets it up and runs it, in CI too).
// It creates a data center of three nodes, writes to it over CQL, scales it
// up to four nodes and back down to three, backs it up to an S3-compatible
// store (Garage), changes the data and restores the backup.
//
// It runs when KIND_E2E_NAMESPACE names the namespace to use, where the
// garage Deployment and the garage-credentials secret of
// operator/hack/kind/garage.yaml exist. The test reaches the pods at their
// IPs (CQL listens there only), so the host must route the cluster's pod
// network: e2e.sh adds the routes.
package kind

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	"github.com/pbonard/cassandra-room/internal/operator/catalog"
	"github.com/pbonard/cassandra-room/internal/operator/names"
	"github.com/pbonard/cassandra-room/internal/operator/objstore"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

const (
	clusterName = "e2e"
	dcName      = "dc1"
	bucket      = "backups"
	// How long a step may take: a node starting, joining or leaving, a
	// backup or a restore.
	stepTimeout = 10 * time.Minute
)

type env struct {
	t     *testing.T
	ctx   context.Context
	c     client.Client
	ns    string
	image string
}

func TestKind(t *testing.T) {
	ns := os.Getenv("KIND_E2E_NAMESPACE")
	if ns == "" {
		t.Skip("KIND_E2E_NAMESPACE is not set (see operator/hack/kind/e2e.sh)")
	}
	image := os.Getenv("CASSANDRA_ROOM_IMAGE")
	if image == "" {
		image = "cassandra-room:e2e"
	}
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, v1.AddToScheme(scheme))
	cfg, err := config.GetConfig()
	require.NoError(t, err)
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	e := &env{t: t, ctx: context.Background(), c: c, ns: ns, image: image}
	t.Cleanup(func() {
		if t.Failed() {
			e.logState()
		}
	})

	// A data center of three nodes, one rack per zone (kind worker).
	t.Log("creating a data center of 3 nodes")
	cl := e.cluster(3)
	require.NoError(t, c.Create(e.ctx, cl))
	e.waitReady(3)

	// Writes over CQL, replicated three times.
	s := e.session()
	require.NoError(t, s.Query(`CREATE KEYSPACE app WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}`).Exec())
	require.NoError(t, s.Query(`CREATE TABLE app.kv (k int PRIMARY KEY, v text)`).Exec())
	want := map[int]string{}
	e.write(s, want, 0, 500, "v1")
	e.check(s, want, gocql.Quorum)
	// Conditional writes (Accord), also where a key has a single replica.
	require.NoError(t, s.Query(`CREATE KEYSPACE single WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1}`).Exec())
	require.NoError(t, s.Query(`CREATE TABLE single.cas (k int PRIMARY KEY, v int)`).Exec())
	e.cas(s, 0)
	s.Close()

	// A pod recreated comes back at another IP: its node is still the
	// replica of the epochs before, and conditional writes go on, on the
	// keys it alone holds too.
	t.Log("recreating a pod")
	e.recreatePod()
	e.waitReady(3)
	s = e.session()
	e.check(s, want, gocql.Quorum)
	e.cas(s, 1)
	s.Close()

	// Scale up: the fourth node bootstraps and takes its share of the data.
	t.Log("scaling up to 4 nodes")
	e.resize(4)
	e.waitReady(4)
	s = e.session()
	e.check(s, want, gocql.Quorum)
	e.write(s, want, 500, 600, "v1")
	s.Close()

	// Scale down: a node leaves, streaming its data to the others.
	t.Log("scaling down to 3 nodes")
	e.resize(3)
	e.waitReady(3)
	s = e.session()
	// At ALL, every replica must have every row: the decommission streamed
	// what the node held.
	e.check(s, want, gocql.All)

	// A backup to Garage.
	t.Log("backing up")
	require.NoError(t, c.Create(e.ctx, &v1.CassandraRoomBackup{
		ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: ns},
		Spec:       v1.CassandraRoomBackupSpec{Cluster: clusterName, Keyspaces: []string{"app"}},
	}))
	b := &v1.CassandraRoomBackup{}
	e.eventually("backup b1 to succeed", func() (bool, string) {
		if err := c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: "b1"}, b); err != nil {
			return false, err.Error()
		}
		require.NotEqual(t, v1.BackupFailed, b.Status.Phase, "backup failed: %s", b.Status.Message)
		return b.Status.Phase == v1.BackupSucceeded, fmt.Sprintf("%s %s", b.Status.Phase, b.Status.Message)
	})
	e.checkBucket("b1")

	// Changes after the backup: deleted, updated and new rows.
	backedUp := map[int]string{}
	for k, v := range want {
		backedUp[k] = v
	}
	for k := 0; k < 100; k++ {
		require.NoError(t, s.Query(`DELETE FROM app.kv WHERE k = ?`, k).Consistency(gocql.All).Exec())
		delete(want, k)
	}
	e.write(s, want, 100, 200, "v2")
	e.write(s, want, 600, 700, "v2")
	e.check(s, want, gocql.All)
	s.Close()

	// The restore brings the backup's rows back, and only those.
	t.Log("restoring")
	require.NoError(t, c.Create(e.ctx, &v1.CassandraRoomRestore{
		ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: ns},
		Spec:       v1.CassandraRoomRestoreSpec{Cluster: clusterName, Backup: "b1", Keyspaces: []string{"app"}},
	}))
	r := &v1.CassandraRoomRestore{}
	e.eventually("restore r1 to succeed", func() (bool, string) {
		if err := c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: "r1"}, r); err != nil {
			return false, err.Error()
		}
		require.NotEqual(t, v1.BackupFailed, r.Status.Phase, "restore failed: %s", r.Status.Message)
		return r.Status.Phase == v1.BackupSucceeded, fmt.Sprintf("%s %s", r.Status.Phase, r.Status.Message)
	})
	s = e.session()
	e.check(s, backedUp, gocql.All)
	s.Close()

	// Deleting the cluster deletes its data center, whose finalizer deletes
	// the volumes.
	t.Log("deleting the cluster")
	require.NoError(t, c.Delete(e.ctx, &v1.CassandraRoomCluster{ObjectMeta: metav1.ObjectMeta{Name: clusterName, Namespace: ns}}))
	e.eventually("the cluster, its data center, pods and volumes to be gone", func() (bool, string) {
		var left []string
		if err := c.Get(e.ctx, client.ObjectKey{Namespace: ns, Name: clusterName}, &v1.CassandraRoomCluster{}); !apierrors.IsNotFound(err) {
			left = append(left, "the cluster")
		}
		if _, err := e.datacenter(); !apierrors.IsNotFound(err) {
			left = append(left, "the data center")
		}
		sel := client.MatchingLabels{names.LabelCluster: clusterName}
		pods, claims := &corev1.PodList{}, &corev1.PersistentVolumeClaimList{}
		require.NoError(t, c.List(e.ctx, pods, client.InNamespace(ns), sel))
		require.NoError(t, c.List(e.ctx, claims, client.InNamespace(ns), sel))
		if n := len(pods.Items); n > 0 {
			left = append(left, fmt.Sprintf("%d pods", n))
		}
		if n := len(claims.Items); n > 0 {
			left = append(left, fmt.Sprintf("%d volume claims", n))
		}
		return len(left) == 0, strings.Join(left, ", ")
	})
}

// cluster is the test's cluster of one data center of size nodes.
func (e *env) cluster(size int32) *v1.CassandraRoomCluster {
	small := resource.MustParse("1Gi")
	return &v1.CassandraRoomCluster{
		ObjectMeta: metav1.ObjectMeta{Name: clusterName, Namespace: e.ns},
		Spec: v1.CassandraRoomClusterSpec{
			Image: e.image,
			Datacenters: []v1.DatacenterTemplate{{
				Name: dcName,
				Size: size,
				Racks: []v1.Rack{
					{Name: "a", NodeAffinityLabels: map[string]string{"topology.kubernetes.io/zone": "zone-a"}},
					{Name: "b", NodeAffinityLabels: map[string]string{"topology.kubernetes.io/zone": "zone-b"}},
					{Name: "c", NodeAffinityLabels: map[string]string{"topology.kubernetes.io/zone": "zone-c"}},
				},
				Storage: v1.StorageSpec{Size: &small},
				Pod: v1.PodOptions{
					// A fourth node shares a worker with another (three workers).
					AllowMultipleNodesPerWorker: true,
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("256Mi")},
						Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
					},
				},
			}},
			Backup: &v1.S3Storage{
				Bucket:            bucket,
				Region:            "garage",
				Endpoint:          fmt.Sprintf("http://garage.%s.svc:3900", e.ns),
				ForcePathStyle:    true,
				CredentialsSecret: &v1.SecretRef{SecretName: "garage-credentials"},
			},
		},
	}
}

// resize sets the data center's size in the cluster.
func (e *env) resize(size int32) {
	cl := &v1.CassandraRoomCluster{}
	require.NoError(e.t, e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: clusterName}, cl))
	patch := client.MergeFrom(cl.DeepCopy())
	cl.Spec.Datacenters[0].Size = size
	require.NoError(e.t, e.c.Patch(e.ctx, cl, patch))
}

// waitReady waits for the cluster to have seen its last change and for
// its data center to have size nodes, all ready and in the ring.
func (e *env) waitReady(size int) {
	e.eventually(fmt.Sprintf("a ready data center of %d nodes", size), func() (bool, string) {
		cl := &v1.CassandraRoomCluster{}
		if err := e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: clusterName}, cl); err != nil {
			return false, err.Error()
		}
		if cl.Status.ObservedGeneration != cl.Generation || cl.Status.Phase != v1.PhaseReady {
			return false, fmt.Sprintf("cluster %s (generation %d, observed %d)", cl.Status.Phase, cl.Generation, cl.Status.ObservedGeneration)
		}
		dc, err := e.datacenter()
		if err != nil {
			return false, err.Error()
		}
		if dc.Spec.Size != int32(size) || dc.Status.ObservedGeneration != dc.Generation || dc.Status.Phase != v1.PhaseReady {
			return false, fmt.Sprintf("data center %s, size %d (generation %d, observed %d)",
				dc.Status.Phase, dc.Spec.Size, dc.Generation, dc.Status.ObservedGeneration)
		}
		if int(dc.Status.ReadyNodes) != size || len(dc.Status.Nodes) != size {
			return false, fmt.Sprintf("%d nodes, %d ready", len(dc.Status.Nodes), dc.Status.ReadyNodes)
		}
		for _, n := range dc.Status.Nodes {
			if !n.Ready || n.Status != "NORMAL" {
				return false, fmt.Sprintf("node %s: %s, ready %v", n.Pod, n.Status, n.Ready)
			}
		}
		pods := &corev1.PodList{}
		if err := e.c.List(e.ctx, pods, client.InNamespace(e.ns), client.MatchingLabels{names.LabelCluster: clusterName}); err != nil {
			return false, err.Error()
		}
		if len(pods.Items) != size {
			return false, fmt.Sprintf("%d pods", len(pods.Items))
		}
		return true, ""
	})
}

func (e *env) datacenter() (*v1.CassandraRoomDatacenter, error) {
	dc := &v1.CassandraRoomDatacenter{}
	return dc, e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: clusterName + "-" + dcName}, dc)
}

// session logs in as the superuser the operator created, to every node at
// its pod IP.
func (e *env) session() *gocql.Session {
	secret := &corev1.Secret{}
	require.NoError(e.t, e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: names.SuperuserSecret(clusterName)}, secret))
	dc, err := e.datacenter()
	require.NoError(e.t, err)
	var hosts []string
	for _, n := range dc.Status.Nodes {
		pod := &corev1.Pod{}
		require.NoError(e.t, e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: n.Pod}, pod))
		require.NotEmpty(e.t, pod.Status.PodIP, n.Pod)
		hosts = append(hosts, pod.Status.PodIP)
	}
	c := gocql.NewCluster(hosts...)
	c.Authenticator = gocql.PasswordAuthenticator{Username: string(secret.Data["username"]), Password: string(secret.Data["password"])}
	c.Timeout, c.ConnectTimeout = 20*time.Second, 10*time.Second
	c.Consistency = gocql.Quorum
	c.RetryPolicy = &gocql.SimpleRetryPolicy{NumRetries: 3}
	var s *gocql.Session
	e.eventually("a CQL session", func() (bool, string) {
		if s, err = c.CreateSession(); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
	return s
}

// write writes keys [from, to) with values value-<key>, at QUORUM.
func (e *env) write(s *gocql.Session, want map[int]string, from, to int, value string) {
	for k := from; k < to; k++ {
		v := fmt.Sprintf("%s-%d", value, k)
		require.NoError(e.t, s.Query(`INSERT INTO app.kv (k, v) VALUES (?, ?)`, k, v).Exec(), "key %d", k)
		want[k] = v
	}
}

// cas runs conditional writes on keys over the whole token range of
// single.cas (one replica each, so on every node): round 0 inserts each
// with v = 1 (IF NOT EXISTS), round r sets it from r to r + 1 (IF v = r).
// Each must be applied.
func (e *env) cas(s *gocql.Session, round int) {
	for k := 0; k < 64; k++ {
		q := s.Query(`UPDATE single.cas SET v = ? WHERE k = ? IF v = ?`, round+1, k, round)
		if round == 0 {
			q = s.Query(`INSERT INTO single.cas (k, v) VALUES (?, 1) IF NOT EXISTS`, k)
		}
		applied, err := q.MapScanCAS(map[string]any{})
		require.NoError(e.t, err, "round %d, key %d", round, k)
		require.True(e.t, applied, "round %d, key %d", round, k)
	}
}

// recreatePod deletes the data center's first pod and waits for its
// replacement to be running at another IP.
func (e *env) recreatePod() {
	dc, err := e.datacenter()
	require.NoError(e.t, err)
	name := dc.Status.Nodes[0].Pod
	pod := &corev1.Pod{}
	require.NoError(e.t, e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: name}, pod))
	oldIP, oldUID := pod.Status.PodIP, pod.UID
	require.NoError(e.t, e.c.Delete(e.ctx, pod))
	e.eventually(fmt.Sprintf("pod %s recreated at another IP than %s", name, oldIP), func() (bool, string) {
		p := &corev1.Pod{}
		if err := e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: name}, p); err != nil {
			return false, err.Error()
		}
		if p.UID == oldUID || p.Status.PodIP == "" {
			return false, "not recreated yet"
		}
		if p.Status.PodIP == oldIP {
			// The same IP again: nothing to test; recreate it once more.
			require.NoError(e.t, e.c.Delete(e.ctx, p))
			oldUID = p.UID
			return false, "recreated at the same IP"
		}
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				return true, ""
			}
		}
		return false, "not ready"
	})
}

// check reads the whole table at cl and compares it with want.
func (e *env) check(s *gocql.Session, want map[int]string, cl gocql.Consistency) {
	got := map[int]string{}
	iter := s.Query(`SELECT k, v FROM app.kv`).Consistency(cl).PageSize(200).Iter()
	var k int
	var v string
	for iter.Scan(&k, &v) {
		got[k] = v
	}
	require.NoError(e.t, iter.Close())
	if len(got) != len(want) {
		var missing, extra []int
		for k := range want {
			if _, ok := got[k]; !ok {
				missing = append(missing, k)
			}
		}
		for k := range got {
			if _, ok := want[k]; !ok {
				extra = append(extra, k)
			}
		}
		sort.Ints(missing)
		sort.Ints(extra)
		e.t.Fatalf("read %d rows at %v, want %d: missing %v, extra %v", len(got), cl, len(want), first(missing), first(extra))
	}
	require.Equal(e.t, want, got, "rows read at %v", cl)
}

func first(ks []int) []int {
	if len(ks) > 20 {
		return ks[:20]
	}
	return ks
}

// checkBucket checks the backup's objects in Garage: each node's manifest,
// the schema and the index of the data center, and the files they name.
func (e *env) checkBucket(backup string) {
	secret := &corev1.Secret{}
	require.NoError(e.t, e.c.Get(e.ctx, client.ObjectKey{Namespace: e.ns, Name: "garage-credentials"}, secret))
	pods := &corev1.PodList{}
	require.NoError(e.t, e.c.List(e.ctx, pods, client.InNamespace(e.ns), client.MatchingLabels{"app": "garage"}))
	require.Len(e.t, pods.Items, 1)
	store, err := objstore.NewS3(e.ctx, objstore.S3Options{
		Bucket: bucket, Region: "garage", PathStyle: true,
		Endpoint:  fmt.Sprintf("http://%s:3900", pods.Items[0].Status.PodIP),
		AccessKey: string(secret.Data["access_key_id"]), SecretKey: string(secret.Data["secret_access_key"]),
	})
	require.NoError(e.t, err)
	_, err = store.Stat(e.ctx, catalog.IndexKey(clusterName, backup, dcName))
	require.NoError(e.t, err, "the data center's index")
	_, err = store.Stat(e.ctx, catalog.SchemaKey(clusterName, backup, dcName))
	require.NoError(e.t, err, "the data center's schema")
	dc, err := e.datacenter()
	require.NoError(e.t, err)
	files := 0
	for _, n := range dc.Status.Nodes {
		m := &catalog.Manifest{}
		require.NoError(e.t, catalog.GetJSON(e.ctx, store, catalog.ManifestKey(clusterName, backup, dcName, n.Pod), m), n.Pod)
		f, _ := m.Size()
		files += f
	}
	require.Positive(e.t, files, "files backed up")
	data, err := store.List(e.ctx, clusterName+"/data/")
	require.NoError(e.t, err)
	require.NotEmpty(e.t, data)
	e.t.Logf("backup %s: %d files in the manifests, %d objects stored", backup, files, len(data))
}

// eventually polls cond every 5 seconds for stepTimeout, logging its state
// when it changes.
func (e *env) eventually(what string, cond func() (bool, string)) {
	e.t.Helper()
	deadline := time.Now().Add(stepTimeout)
	last := ""
	for {
		ok, state := cond()
		if ok {
			return
		}
		if state != last {
			e.t.Logf("waiting for %s: %s", what, state)
			last = state
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out after %v waiting for %s: %s", stepTimeout, what, state)
		}
		time.Sleep(5 * time.Second)
	}
}

// logState logs the objects' statuses, for a failed run (e2e.sh also
// collects the pods' logs).
func (e *env) logState() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, o := range []client.Object{&v1.CassandraRoomCluster{}, &v1.CassandraRoomDatacenter{}, &v1.CassandraRoomBackup{}, &v1.CassandraRoomRestore{}} {
		var key client.ObjectKey
		switch o.(type) {
		case *v1.CassandraRoomCluster:
			key = client.ObjectKey{Namespace: e.ns, Name: clusterName}
		case *v1.CassandraRoomDatacenter:
			key = client.ObjectKey{Namespace: e.ns, Name: clusterName + "-" + dcName}
		case *v1.CassandraRoomBackup:
			key = client.ObjectKey{Namespace: e.ns, Name: "b1"}
		case *v1.CassandraRoomRestore:
			key = client.ObjectKey{Namespace: e.ns, Name: "r1"}
		}
		if err := e.c.Get(ctx, key, o); err != nil {
			if !apierrors.IsNotFound(err) && !errors.Is(err, context.DeadlineExceeded) {
				e.t.Logf("%T %s: %v", o, key.Name, err)
			}
			continue
		}
		e.t.Logf("%T %s: %s", o, key.Name, strings.TrimSpace(fmt.Sprintf("%+v", statusOf(o))))
	}
}

func statusOf(o client.Object) any {
	switch o := o.(type) {
	case *v1.CassandraRoomCluster:
		return o.Status
	case *v1.CassandraRoomDatacenter:
		return o.Status
	case *v1.CassandraRoomBackup:
		return o.Status
	case *v1.CassandraRoomRestore:
		return o.Status
	}
	return nil
}
