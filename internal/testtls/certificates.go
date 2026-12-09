// Package testtls issues ephemeral credentials for local integration tests.
package testtls

import (
	"crypto/tls"
	"net/http"
	"testing"

	"distributed_world_engine/internal/transporttls"
)

// Issue creates local test certificate files and an HTTP client TLS configuration.
func Issue(t *testing.T) (serverCert, serverKey, rootsPath, leafCert, leafKey string, client *tls.Config) {
	t.Helper()
	server, access, err := transporttls.IssueLoopback(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	secured, err := access.HTTP(&http.Client{})
	if err != nil {
		t.Fatal(err)
	}
	config := secured.Transport.(*http.Transport).TLSClientConfig
	config.MinVersion = tls.VersionTLS13
	return server.CertFile, server.KeyFile, access.CAFile, access.CertFile, access.KeyFile, config
}
