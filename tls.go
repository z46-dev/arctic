package arctic

import (
	"crypto/tls"
	"fmt"
)

// serverTLSConfig loads a certificate pair and creates an HTTPS-compatible TLS config.
func serverTLSConfig(certFile string, keyFile string) (config *tls.Config, err error) {
	var certificate tls.Certificate
	if certificate, err = tls.LoadX509KeyPair(certFile, keyFile); err != nil {
		err = fmt.Errorf("arctic: load TLS certificate and key: %w", err)
		return
	}

	config = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{certificate},
	}

	return
}
