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
	"os"
	"path/filepath"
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
// client's certificate; a renewed secret is served without a restart.
func TestServerTLS(t *testing.T) {
	dir := t.TempDir()
	put := func(ca, cert, key []byte, at time.Time) {
		for name, b := range map[string][]byte{"ca.crt": ca, "tls.crt": cert, "tls.key": key} {
			p := filepath.Join(dir, name)
			require.NoError(t, os.WriteFile(p, b, 0o600))
			require.NoError(t, os.Chtimes(p, at, at))
		}
	}
	ca, cert, key := testCerts(t)
	put(ca, cert, key, time.Now().Add(-time.Minute))
	cfg, mgmtCfg, err := ManagementTLS(dir)
	require.NoError(t, err)
	require.NotNil(t, mgmtCfg)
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

	// The secret renewed, with a new CA: the new certificates are taken,
	// the old ones refused.
	ca2, cert2, key2 := testCerts(t)
	put(ca2, cert2, key2, time.Now())
	pool2 := x509.NewCertPool()
	require.True(t, pool2.AppendCertsFromPEM(ca2))
	_, err = New(clientConfig(t, pool2, cert2, key2)).RestoreStatus(ctx, addr, "r1")
	require.ErrorIs(t, err, ErrNoJob)
	_, err = New(clientConfig(t, pool, cert, key)).RestoreStatus(ctx, addr, "r1")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrNoJob)
	// The agent's client to the management API presents the new one too.
	_, err = New(mgmtCfg).RestoreStatus(ctx, addr, "r1")
	require.ErrorIs(t, err, ErrNoJob)

	require.NoError(t, os.Remove(filepath.Join(dir, "ca.crt")))
	_, _, err = ManagementTLS(dir)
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
