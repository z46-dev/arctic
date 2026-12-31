package util

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TLSCertificateFiles creates a local certificate pair trusted by the returned pool.
func TLSCertificateFiles(t testing.TB) (certFile string, keyFile string, rootCAs *x509.CertPool) {
	t.Helper()

	var (
		privateKey  *ecdsa.PrivateKey
		certificate []byte
		key         []byte
		keyDER      []byte
		err         error
	)

	if privateKey, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader); err != nil {
		t.Fatalf("generate TLS private key: %v", err)
	}

	var template x509.Certificate = x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}

	if certificate, err = x509.CreateCertificate(rand.Reader, &template, &template, &privateKey.PublicKey, privateKey); err != nil {
		t.Fatalf("create TLS certificate: %v", err)
	}

	if keyDER, err = x509.MarshalPKCS8PrivateKey(privateKey); err != nil {
		t.Fatalf("marshal TLS private key: %v", err)
	}

	certificate = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate})
	key = pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	certFile = filepath.Join(t.TempDir(), "cert.pem")
	keyFile = filepath.Join(t.TempDir(), "key.pem")
	if err = os.WriteFile(certFile, certificate, 0600); err != nil {
		t.Fatalf("write TLS certificate: %v", err)
	}

	if err = os.WriteFile(keyFile, key, 0600); err != nil {
		t.Fatalf("write TLS private key: %v", err)
	}

	rootCAs = x509.NewCertPool()
	if !rootCAs.AppendCertsFromPEM(certificate) {
		t.Fatal("append test TLS certificate to root pool")
	}

	return
}
