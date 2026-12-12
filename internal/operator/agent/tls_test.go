package agent

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// testCerts returns a CA's PEM and a certificate and key it signed.
func testCerts(t *testing.T) (ca, cert, key []byte) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "node"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, caTmpl, &leafKey.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// TestServerTLS: with the management secret, the agent's API requires the
// client's certificate.
func TestServerTLS(t *testing.T) {
	ca, cert, key := testCerts(t)
	cfg, err := ServerTLS(ca, cert, key)
	require.NoError(t, err)
	srv := httptest.NewUnstartedServer((&Agent{}).Handler())
	srv.TLS = cfg
	srv.StartTLS()
	defer srv.Close()
	addr := srv.Listener.Addr().String()
	ctx := context.Background()

	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(ca))
	// Without a certificate: refused at the handshake.
	_, err = New(clientConfig(t, pool, nil, nil)).RestoreStatus(ctx, addr, "r1")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNoJob)
	// With one: answered (no such job).
	_, err = New(clientConfig(t, pool, cert, key)).RestoreStatus(ctx, addr, "r1")
	require.ErrorIs(t, err, ErrNoJob)
	// Plain HTTP is not served.
	_, err = New(nil).RestoreStatus(ctx, addr, "r1")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNoJob)

	_, err = ServerTLS(nil, cert, key)
	require.Error(t, err, "a CA is needed")
}

func clientConfig(t *testing.T, roots *x509.CertPool, cert, key []byte) *tls.Config {
	cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	if cert != nil {
		pair, err := tls.X509KeyPair(cert, key)
		require.NoError(t, err)
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg
}
