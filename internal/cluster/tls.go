package cluster

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"

	"github.com/pbonard/cassandra-room/internal/tlsfiles"
)

// TLSConfig builds the internode TLS configuration from PEM files
// (server_encryption_options with mutual authentication): the node's
// certificate and key, and the CA its peers' certificates must chain to.
// The files are read again when they change (renewed certificates): each
// handshake takes them as they are. Peers are checked against the CA;
// MessagingOptions.VerifyHostname also checks their names
// (require_endpoint_verification).
func TLSConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
	f := &tlsfiles.Files{CertFile: certFile, KeyFile: keyFile, CAFile: caFile}
	cert, pool, err := f.Load()
	if err != nil {
		return nil, fmt.Errorf("cluster: loading the internode certificate and CA: %w", err)
	}
	if cert == nil || pool == nil {
		return nil, errors.New("cluster: internode TLS needs a certificate, its key and a CA")
	}
	return newTLSConfig(f.Load), nil
}

// NewTLSConfig is TLSConfig from a loaded certificate and CA pool.
func NewTLSConfig(cert tls.Certificate, roots *x509.CertPool) *tls.Config {
	return newTLSConfig(func() (*tls.Certificate, *x509.CertPool, error) { return &cert, roots, nil })
}

// newTLSConfig serves and dials with what load returns at each handshake.
// The same configuration serves (GetConfigForClient) and dials (Clone,
// then tls.Client): dialing verifies the server's chain itself, against
// the current CA.
func newTLSConfig(load func() (*tls.Certificate, *x509.CertPool, error)) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			cert, roots, err := load()
			if err != nil {
				return nil, err
			}
			return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{*cert},
				ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}, nil
		},
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, _, err := load()
			return cert, err
		},
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, _, err := load()
			return cert, err
		},
		InsecureSkipVerify: true, // verified below, against the current CA
		VerifyConnection: func(cs tls.ConnectionState) error {
			_, roots, err := load()
			if err != nil {
				return err
			}
			if len(cs.PeerCertificates) == 0 {
				return errors.New("cluster: peer sent no certificate")
			}
			inter := x509.NewCertPool()
			for _, c := range cs.PeerCertificates[1:] {
				inter.AddCert(c)
			}
			_, err = cs.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter,
				KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}})
			return err
		},
	}
}
