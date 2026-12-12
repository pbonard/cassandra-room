package dc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/pbonard/cassandra-room/internal/operator/agent"
	"github.com/pbonard/cassandra-room/internal/operator/mgmt"
	v1 "github.com/pbonard/cassandra-room/operator/api/v1alpha1"
)

// TestClientsKeptPerSecret: with management TLS, reconciles share one
// client (and its connections) per secret, until the secret changes.
func TestClientsKeptPerSecret(t *testing.T) {
	ctx := context.Background()
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "mgmt", Namespace: "ns"}}
	c := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).WithObjects(secret).Build()
	d := &v1.CassandraRoomDatacenter{ObjectMeta: metav1.ObjectMeta{Name: "dc1", Namespace: "ns"}}
	d.Spec.TLS.Management = &v1.SecretRef{SecretName: "mgmt"}
	mgmtFor, agentsFor := MgmtClients(c), AgentClients(c)

	m1, err := mgmtFor(ctx, d)
	require.NoError(t, err)
	m2, err := mgmtFor(ctx, d)
	require.NoError(t, err)
	require.Same(t, m1.(*mgmt.HTTPClient), m2.(*mgmt.HTTPClient), "one client per secret")
	a1, err := agentsFor(ctx, d)
	require.NoError(t, err)
	a2, err := agentsFor(ctx, d)
	require.NoError(t, err)
	require.Same(t, a1.(*agent.HTTPClient), a2.(*agent.HTTPClient))

	// The secret renewed: a new client.
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(secret), secret))
	secret.Data = map[string][]byte{"renewed": []byte("yes")}
	require.NoError(t, c.Update(ctx, secret))
	m3, err := mgmtFor(ctx, d)
	require.NoError(t, err)
	require.NotSame(t, m1.(*mgmt.HTTPClient), m3.(*mgmt.HTTPClient))
	a3, err := agentsFor(ctx, d)
	require.NoError(t, err)
	require.NotSame(t, a1.(*agent.HTTPClient), a3.(*agent.HTTPClient))
}
