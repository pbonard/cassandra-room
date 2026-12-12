package manage

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestRequireClientCert: everything but the probes and metrics needs a
// verified client certificate.
func TestRequireClientCert(t *testing.T) {
	h := RequireClientCert(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	verified := &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{}}}}
	for _, c := range []struct {
		method, path string
		tls          *tls.ConnectionState
		want         int
	}{
		{"GET", "/api/v1/health", nil, http.StatusOK},
		{"GET", "/api/v1/ready", &tls.ConnectionState{}, http.StatusOK},
		{"GET", "/metrics", &tls.ConnectionState{}, http.StatusOK},
		{"GET", "/api/v1/nodes", &tls.ConnectionState{}, http.StatusUnauthorized},
		{"POST", "/api/v1/decommission", nil, http.StatusUnauthorized},
		{"POST", "/api/v1/health", &tls.ConnectionState{}, http.StatusUnauthorized},
		{"POST", "/api/v1/decommission", verified, http.StatusOK},
		{"GET", "/api/v1/nodes", verified, http.StatusOK},
	} {
		r := httptest.NewRequest(c.method, c.path, nil)
		r.TLS = c.tls
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("%s %s (tls %v): %d, want %d", c.method, c.path, c.tls != nil, w.Code, c.want)
		}
	}
}
