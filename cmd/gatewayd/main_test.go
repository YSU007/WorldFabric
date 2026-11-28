package main

import (
	"context"
	"crypto/tls"
	"flag"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/gateway"
	"distributed_world_engine/profiles/mmo"
)

func TestResolveJoinTokenPrecedence(t *testing.T) {
	t.Setenv("DWE_JOIN_TOKEN", "environment-credential")
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("file-credential\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "environment", want: "environment-credential"},
		{name: "flag", args: []string{"-join-token=command-credential"}, want: "command-credential"},
		{name: "explicit empty", args: []string{"-join-token="}},
		{name: "file", args: []string{"-join-token-file", path}, want: "file-credential"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := flag.NewFlagSet("gatewayd", flag.ContinueOnError)
			token := flags.String("join-token", "", "")
			file := flags.String("join-token-file", "", "")
			if err := flags.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			if got, err := resolveJoinToken(flags, *token, *file); err != nil || got != tc.want {
				t.Fatalf("credential precedence differs from expected source: %v", err)
			}
		})
	}
	for _, raw := range []string{"-join-token=", "-join-token=confidential-command-value"} {
		err := run(context.Background(), []string{raw, "-join-token-file", path})
		if err == nil || !strings.Contains(err.Error(), "provide only one") ||
			strings.Contains(err.Error(), "confidential-command-value") || strings.Contains(err.Error(), "file-credential") {
			t.Fatal("conflicting credential sources were accepted or disclosed")
		}
	}
}

func TestReadJoinTokenFileRejectsOversizedAndInvalidValues(t *testing.T) {
	if got, err := readJoinTokenFile(t.TempDir()); err == nil || got != "" {
		t.Fatal("a nonregular credential path was accepted")
	}
	for _, tc := range []struct {
		name string
		data string
	}{
		{name: "oversized", data: strings.Repeat("x", maxJoinTokenFileSize+1)},
		{name: "empty", data: "\r\n"},
		{name: "multiple values", data: "secret-first\nsecret-second\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			if got, err := readJoinTokenFile(path); err == nil || got != "" || strings.Contains(err.Error(), "secret-") {
				t.Fatal("invalid credential was accepted or disclosed")
			}
		})
	}
}

func TestServeHTTPAndTLS(t *testing.T) {
	certificate := httptest.NewTLSServer(http.NotFoundHandler())
	defer certificate.Close()
	for _, https := range []bool{false, true} {
		scheme := "http"
		client := http.DefaultClient
		var config *tls.Config
		if https {
			scheme = "https"
			client = certificate.Client()
			config = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: certificate.TLS.Certificates}
		}
		t.Run(scheme, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			gameConfig := mmo.DefaultConfig()
			gameConfig.Bounds = foundation.Bounds{
				Min: foundation.Vec2{X: -64, Y: -64},
				Max: foundation.Vec2{X: 64, Y: 64},
			}
			local, err := makeLocal(gameConfig.Bounds, gameConfig.TickInterval)
			if err != nil {
				t.Fatal(err)
			}
			game, err := mmo.New(local, gameConfig)
			if err != nil {
				t.Fatal(err)
			}
			session, err := gateway.New(game, gateway.Config{JoinToken: "test-credential"})
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			done := make(chan error, 1)
			go func() { done <- serve(ctx, game, session, session, listener, config) }()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://"+listener.Addr().String()+"/healthz", nil)
			if err != nil {
				t.Fatal(err)
			}
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if response.StatusCode != http.StatusOK || (response.TLS != nil) != https {
				t.Fatalf("response status %d, TLS present %t", response.StatusCode, response.TLS != nil)
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatalf("gateway shutdown: %v", err)
			}
		})
	}
}
