package transporttls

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
	"time"
)

// IssueLoopback writes an ephemeral mutual TLS identity to a caller-owned
// sandbox directory. It leaves the root signing key in memory only.
func IssueLoopback(dir string) (Server, Client, error) {
	server := Server{CertFile: filepath.Join(dir, "server.pem"), KeyFile: filepath.Join(dir, "server-key.pem")}
	client := Client{CAFile: filepath.Join(dir, "ca.pem"), CertFile: filepath.Join(dir, "client.pem"), KeyFile: filepath.Join(dir, "client-key.pem")}
	now := time.Now()
	template := func(serial int64) *x509.Certificate {
		return &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: now.Add(-time.Minute),
			NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
	}
	root := template(1)
	root.IsCA, root.BasicConstraintsValid = true, true
	root.KeyUsage |= x509.KeyUsageCertSign
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return Server{}, Client{}, err
	}
	issue := func(path string, cert *x509.Certificate, key *ecdsa.PrivateKey) error {
		der, err := x509.CreateCertificate(rand.Reader, cert, root, &key.PublicKey, rootKey)
		if err != nil {
			return err
		}
		return os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	}
	if err := issue(client.CAFile, root, rootKey); err != nil {
		return Server{}, Client{}, err
	}
	serverLeaf, clientLeaf := template(2), template(3)
	serverLeaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	serverLeaf.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
	clientLeaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	for _, leaf := range []struct {
		cert          *x509.Certificate
		path, keyPath string
	}{{serverLeaf, server.CertFile, server.KeyFile}, {clientLeaf, client.CertFile, client.KeyFile}} {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			return Server{}, Client{}, err
		}
		if err := issue(leaf.path, leaf.cert, key); err != nil {
			return Server{}, Client{}, err
		}
		externalKey, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			return Server{}, Client{}, err
		}
		if err := os.WriteFile(leaf.keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: externalKey}), 0o600); err != nil {
			return Server{}, Client{}, err
		}
	}
	return server, client, nil
}
