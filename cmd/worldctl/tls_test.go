package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRunJournalUsesAuthorityMutualTLS(t *testing.T) {
	dir := t.TempDir()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		t.Fatal(err)
	}
	key, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	clientRoots := x509.NewCertPool()
	clientRoots.AddCert(certificate)

	var calls atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/v3/kv/range" || len(r.TLS.VerifiedChains) == 0 {
			t.Errorf("unexpected authenticated authority request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "wrong request", http.StatusBadRequest)
			return
		}
		_, _ = fmt.Fprint(w, `{"header":{"revision":"1"}}`)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS12, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientRoots}
	server.StartTLS()
	defer server.Close()

	storeCA := writeAuthorityTLSFile(t, dir, "server.pem", "CERTIFICATE", server.Certificate().Raw)
	clientCert := writeAuthorityTLSFile(t, dir, "client.pem", "CERTIFICATE", der)
	clientKey := writeAuthorityTLSFile(t, dir, "client.key", "PRIVATE KEY", key)
	if err := run(context.Background(), journalArgs(server.URL, "-store-ca-file", storeCA), io.Discard, io.Discard); err == nil || calls.Load() != 0 {
		t.Fatalf("authority accepted a missing client certificate: %v", err)
	}
	args := journalArgs(server.URL, "-store-ca-file", storeCA, "-store-cert-file", clientCert, "-store-key-file", clientKey)
	if err := run(context.Background(), args, io.Discard, io.Discard); err != nil || calls.Load() == 0 {
		t.Fatalf("worldctl did not authenticate to the authority: %v", err)
	}
}

func TestRunRejectsPlaintextAuthorityWithTLSFlags(t *testing.T) {
	args := journalArgs("https://127.0.0.1:1,http://127.0.0.1:2", "-store-ca-file", "missing.pem")
	err := run(context.Background(), args, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "require HTTPS endpoints") {
		t.Fatalf("mixed authority endpoint schemes were not rejected: %v", err)
	}
}

func writeAuthorityTLSFile(t *testing.T, dir, name, kind string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
