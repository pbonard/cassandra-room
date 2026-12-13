package manage

import (
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestProfiles: the profiles are served besides the API, and like it need a
// client certificate under RequireClientCert.
func TestProfiles(t *testing.T) {
	api := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	verified := &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{}}}}
	for _, c := range []struct {
		h    http.Handler
		path string
		tls  *tls.ConnectionState
		want int
	}{
		{Profiles(api), "/debug/pprof/goroutine?debug=2", nil, http.StatusOK},
		{Profiles(api), "/debug/pprof/", nil, http.StatusOK},
		{Profiles(api), "/api/v1/nodes", nil, http.StatusTeapot},
		{api, "/debug/pprof/goroutine?debug=2", nil, http.StatusTeapot},
		{RequireClientCert(Profiles(api)), "/debug/pprof/goroutine?debug=2", &tls.ConnectionState{}, http.StatusUnauthorized},
		{RequireClientCert(Profiles(api)), "/debug/pprof/goroutine?debug=2", verified, http.StatusOK},
	} {
		r := httptest.NewRequest("GET", c.path, nil)
		r.TLS = c.tls
		w := httptest.NewRecorder()
		c.h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("GET %s: %d, want %d", c.path, w.Code, c.want)
		}
		if c.want == http.StatusOK && strings.Contains(c.path, "goroutine") && !strings.Contains(w.Body.String(), "goroutine ") {
			t.Errorf("GET %s: no goroutine stacks in %.200q", c.path, w.Body.String())
		}
	}
}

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
