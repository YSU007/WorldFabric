package transporttls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

func TestAuthorityTLSClientKeepsCertificateOffPeerTransport(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, strconv.Itoa(len(r.TLS.PeerCertificates)))
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequestClientCert}
	server.StartTLS()
	defer server.Close()
	dir := t.TempDir()
	writePEM := func(name, kind string, data []byte) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	root := writePEM("ca.pem", "CERTIFICATE", server.Certificate().Raw)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	leaf := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "authority-client"},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	auth := Client{CAFile: root, CertFile: writePEM("client.pem", "CERTIFICATE", der), KeyFile: writePEM("client.key", "EC PRIVATE KEY", private)}
	base := &http.Client{Timeout: time.Second}
	store, err := auth.AuthorityHTTP(base, []string{server.URL})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := (Client{CAFile: root}).HTTP(base)
	if err != nil {
		t.Fatal(err)
	}
	defer store.CloseIdleConnections()
	defer peer.CloseIdleConnections()
	for _, route := range []struct {
		client *http.Client
		count  string
	}{{store, "1"}, {peer, "0"}, {store, "1"}} {
		response, err := route.client.Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK || string(body) != route.count {
			t.Fatalf("expected %s presented certificates, got %q with error %v", route.count, body, err)
		}
	}
	if base.Transport != nil || store.Timeout != base.Timeout || peer.Timeout != base.Timeout {
		t.Fatal("explicit TLS lost base client settings or mutated the base transport")
	}
	if _, err := auth.AuthorityHTTP(base, []string{server.URL, "http://127.0.0.1:2379"}); err == nil {
		t.Fatal("authority credentials were accepted with a cleartext endpoint")
	}
	if _, err := auth.AuthorityHTTP(base, nil); err == nil {
		t.Fatal("authority credentials were accepted without an authority endpoint")
	}
}

func TestIncompleteTLSOptionsFailBeforeServing(t *testing.T) {
	if cfg, err := (Server{}).Load(); err != nil || cfg != nil {
		t.Fatalf("default listener should remain plain HTTP: %v %v", cfg, err)
	}
	if _, err := (Server{CertFile: "cert.pem"}).Load(); err == nil {
		t.Fatal("a listener certificate requires its corresponding key")
	}
	if _, err := (Client{KeyFile: "client.key"}).HTTP(nil); err == nil {
		t.Fatal("a client private key requires its corresponding certificate")
	}
	base := new(http.Client)
	if client, err := (Client{}).AuthorityHTTP(base, nil); err != nil || client != base {
		t.Fatalf("TLS defaults should preserve the existing HTTP client: %v %v", client, err)
	}
}
