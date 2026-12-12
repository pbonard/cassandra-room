package tlsfiles

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func selfSigned(t *testing.T, name string) (cert, key []byte) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, IsCA: true,
		BasicConstraintsValid: true, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	require.NoError(t, err)
	kd, err := x509.MarshalECPrivateKey(k)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kd})
}

// TestReload: changed files are read again; a change that cannot be read
// keeps the previous certificate.
func TestReload(t *testing.T) {
	dir := t.TempDir()
	f := &Files{CertFile: filepath.Join(dir, "tls.crt"), KeyFile: filepath.Join(dir, "tls.key"), CAFile: filepath.Join(dir, "ca.crt")}
	put := func(cert, key []byte, at time.Time) {
		for p, b := range map[string][]byte{f.CertFile: cert, f.KeyFile: key, f.CAFile: cert} {
			require.NoError(t, os.WriteFile(p, b, 0o600))
			require.NoError(t, os.Chtimes(p, at, at))
		}
	}
	subject := func() string {
		c, pool, err := f.load()
		require.NoError(t, err)
		require.NotNil(t, pool)
		x, err := x509.ParseCertificate(c.Certificate[0])
		require.NoError(t, err)
		return x.Subject.CommonName
	}
	_, err := f.ServerConfig(0)
	require.Error(t, err, "no files yet")

	c1, k1 := selfSigned(t, "one")
	put(c1, k1, time.Now().Add(-2*time.Minute))
	_, err = f.ServerConfig(0)
	require.NoError(t, err)
	require.Equal(t, "one", subject())

	c2, k2 := selfSigned(t, "two")
	put(c2, k2, time.Now().Add(-time.Minute))
	require.Equal(t, "two", subject())

	// Half written: the key does not match its certificate.
	put(c1, k2, time.Now())
	require.Equal(t, "two", subject())
	require.NoError(t, os.Remove(f.CAFile))
	require.Equal(t, "two", subject())
}
