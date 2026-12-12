package remote

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

const kubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: a
  cluster: {server: "https://a.example:6443"}
- name: b
  cluster: {server: "https://b.example:6443"}
users:
- name: u
  user: {token: t}
contexts:
- name: a
  context: {cluster: a, user: u}
- name: b
  context: {cluster: b, user: u}
current-context: a
`

// TestClientsFollowClientConfig: a client is rebuilt when its ClientConfig
// changes (another context), not only when its kubeconfig does.
func TestClientsFollowClientConfig(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(s))
	require.NoError(t, v1.AddToScheme(s))
	cc := &v1.ClientConfig{ObjectMeta: metav1.ObjectMeta{Name: "east", Namespace: "ns", UID: "cc1", Generation: 1},
		Spec: v1.ClientConfigSpec{KubeConfigSecret: v1.SecretRef{SecretName: "kc"}, ContextName: "a"}}
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "kc", Namespace: "ns", UID: "s1"},
		Data: map[string][]byte{"kubeconfig": []byte(kubeconfig)}}
	local := fake.NewClientBuilder().WithScheme(s).WithObjects(cc, sec).Build()
	r := &Clients{Local: local, Scheme: s, Namespace: "ns"}
	ctx := context.Background()

	c1, err := r.Get(ctx, "east")
	require.NoError(t, err)
	c2, err := r.Get(ctx, "east")
	require.NoError(t, err)
	require.Same(t, c1, c2, "cached")

	require.NoError(t, local.Get(ctx, client.ObjectKeyFromObject(cc), cc))
	cc.Spec.ContextName = "b"
	cc.Generation = 2 // as the API server counts spec changes
	require.NoError(t, local.Update(ctx, cc))
	c3, err := r.Get(ctx, "east")
	require.NoError(t, err)
	require.NotSame(t, c1, c3, "rebuilt for the new context")
}
