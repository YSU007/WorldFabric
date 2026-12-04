package managementhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/internal/testtls"
	v1 "distributed_world_engine/management/v1"
)

func TestAuthenticatedClientPinsOriginAndRejectsRedirects(t *testing.T) {
	cert, key, ca, clientCert, clientKey, _ := testtls.Issue(t)
	serverTLS, err := (Settings{CertFile: cert, KeyFile: key, ClientCA: ca}).TLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	start := func(t *testing.T, handler http.HandlerFunc) string {
		t.Helper()
		server := httptest.NewUnstartedServer(handler)
		server.TLS = serverTLS.Clone()
		server.StartTLS()
		t.Cleanup(server.Close)
		return server.URL
	}
	const token = "test-management-origin-token-0123456789"
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}

	var redirected atomic.Int32
	destination := start(t, func(http.ResponseWriter, *http.Request) { redirected.Add(1) })
	const capabilityPath = v1.Prefix + "/capabilities"
	for _, tc := range []struct{ name, redirect string }{
		{"same origin", "/redirected"},
		{"different origin", destination + "/redirected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var initial, authenticated atomic.Int32
			origin := start(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != capabilityPath {
					redirected.Add(1)
					return
				}
				initial.Add(1)
				if r.Header.Get("Authorization") == "Bearer "+token && len(r.TLS.VerifiedChains) > 0 {
					authenticated.Add(1)
				}
				http.Redirect(w, r, tc.redirect, http.StatusTemporaryRedirect)
			})
			client, closeIdle, err := (ClientSettings{Origin: origin, TokenFile: tokenFile, CAFile: ca,
				CertFile: clientCert, KeyFile: clientKey}).Connect()
			if err != nil {
				t.Fatal(err)
			}
			defer closeIdle()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if _, err := client.Capabilities(ctx); !errors.Is(err, v1.ErrUnavailable) {
				t.Fatalf("unexpected redirect result: %v", err)
			}
			if seen, authorized, other := initial.Load(), authenticated.Load(), redirected.Load(); seen != 1 || authorized != 1 || other != 0 {
				t.Fatalf("unexpected requests: configured=%d authenticated=%d redirected=%d", seen, authorized, other)
			}
		})
	}
}
