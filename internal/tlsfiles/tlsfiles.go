// Package tlsfiles serves TLS from PEM files that are reloaded when they
// change, as mounted secrets are when their certificates are renewed: a
// process keeps running across a rotation without a restart.
package tlsfiles

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"
)

// Files are a certificate, its key and a CA, in PEM files. CertFile and
// KeyFile, or CAFile, may be empty.
type Files struct {
	CertFile, KeyFile, CAFile string

	mu     sync.Mutex
	stamps [3]stamp
	loaded bool
	cert   *tls.Certificate
	pool   *x509.CertPool
}

type stamp struct {
	mod  time.Time
	size int64
}

// Load returns the certificate (nil without CertFile) and CA pool (nil
// without CAFile) as the files are now: see load.
func (f *Files) Load() (*tls.Certificate, *x509.CertPool, error) { return f.load() }

// load returns the files' contents, read again if any of them changed
// (modification time or size). A change that cannot be read (a rotation
// half written, say) keeps what was loaded before, and is read again at
// the next call.
func (f *Files) load() (*tls.Certificate, *x509.CertPool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var stamps [3]stamp
	for i, p := range []string{f.CertFile, f.KeyFile, f.CAFile} {
		if p == "" {
			continue
		}
		st, err := os.Stat(p)
		if err != nil {
			return f.keep(err)
		}
		stamps[i] = stamp{st.ModTime(), st.Size()}
	}
	if f.loaded && stamps == f.stamps {
		return f.cert, f.pool, nil
	}
	var cert *tls.Certificate
	if f.CertFile != "" || f.KeyFile != "" {
		c, err := tls.LoadX509KeyPair(f.CertFile, f.KeyFile)
		if err != nil {
			return f.keep(err)
		}
		cert = &c
	}
	var pool *x509.CertPool
	if f.CAFile != "" {
		pem, err := os.ReadFile(f.CAFile)
		if err != nil {
			return f.keep(err)
		}
		pool = x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return f.keep(fmt.Errorf("no certificate in %s", f.CAFile))
		}
	}
	if f.loaded {
		log.Printf("tls: reloaded %s", f.names())
	}
	f.cert, f.pool, f.stamps, f.loaded = cert, pool, stamps, true
	return cert, pool, nil
}

// keep answers with what was loaded before, if anything. f.mu is held.
func (f *Files) keep(err error) (*tls.Certificate, *x509.CertPool, error) {
	if !f.loaded {
		return nil, nil, err
	}
	log.Printf("tls: keeping the previous %s: %v", f.names(), err)
	return f.cert, f.pool, nil
}

func (f *Files) names() string {
	var out string
	for _, p := range []string{f.CertFile, f.KeyFile, f.CAFile} {
		if p != "" {
			if out != "" {
				out += ", "
			}
			out += p
		}
	}
	return out
}

// ServerConfig serves the files' certificate. With a CA, clientAuth says
// whether clients must present a certificate, verified against it.
func (f *Files) ServerConfig(clientAuth tls.ClientAuthType) (*tls.Config, error) {
	cert, _, err := f.load()
	if err != nil {
		return nil, err
	}
	if cert == nil {
		return nil, errors.New("tls: a server needs a certificate and its key")
	}
	if f.CAFile == "" {
		clientAuth = tls.NoClientCert
	}
	config := func() (*tls.Config, error) {
		cert, pool, err := f.load()
		if err != nil {
			return nil, err
		}
		return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*cert},
			ClientCAs: pool, ClientAuth: clientAuth}, nil
	}
	cfg, err := config()
	if err != nil {
		return nil, err
	}
	// Each handshake takes the files as they are.
	cfg.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return config() }
	return cfg, nil
}

// ClientConfig presents the files' certificate, if any, and verifies the
// server's against the CA (the system's roots without one). The server's
// name is not checked, only its chain: peers are reached by address.
func (f *Files) ClientConfig() (*tls.Config, error) {
	if _, _, err := f.load(); err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // the chain is verified below
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, _, err := f.load()
			if err != nil {
				return nil, err
			}
			if cert == nil {
				return &tls.Certificate{}, nil // none to present
			}
			return cert, nil
		},
		VerifyConnection: func(cs tls.ConnectionState) error {
			_, pool, err := f.load()
			if err != nil {
				return err
			}
			return VerifyChain(cs, pool)
		},
	}, nil
}

// VerifyChain verifies a peer's certificate chain against roots (nil: the
// system's).
func VerifyChain(cs tls.ConnectionState, roots *x509.CertPool) error {
	if len(cs.PeerCertificates) == 0 {
		return errors.New("no peer certificate")
	}
	inter := x509.NewCertPool()
	for _, c := range cs.PeerCertificates[1:] {
		inter.AddCert(c)
	}
	_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter})
	return err
}
