package transport

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
)

func TLS(certPath, keyPath, caPath, peer string, server bool) (*tls.Config, error) {
	if peer == "" {
		return nil, fmt.Errorf("peer certificate DNS name is required")
	}
	certificate, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("no CA certificates loaded")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{certificate}}
	if server {
		config.ClientAuth = tls.RequireAndVerifyClientCert
		config.ClientCAs = roots
		config.VerifyConnection = func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 {
				return fmt.Errorf("missing agent certificate")
			}
			return state.PeerCertificates[0].VerifyHostname(peer)
		}
	} else {
		config.RootCAs = roots
		config.ServerName = peer
	}
	return config, nil
}
