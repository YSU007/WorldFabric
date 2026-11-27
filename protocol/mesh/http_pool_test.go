package mesh

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestHTTPClientReusesConcurrentConnections(t *testing.T) {
	const burst = 8
	var accepted, requests atomic.Int32
	arrivals := make(chan struct{}, burst)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) <= burst {
			arrivals <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		WriteJSON(w, http.StatusOK, Empty{})
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			accepted.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	client := NewHTTPClient()
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	startBurst := func() chan error {
		results := make(chan error, burst)
		for range burst {
			go func() {
				results <- Call(ctx, client, server.URL, "/test", "secret", Empty{}, nil)
			}()
		}
		return results
	}
	waitBurst := func(results chan error) {
		t.Helper()
		for range burst {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
	}

	first := startBurst()
	for range burst {
		select {
		case <-arrivals:
		case <-ctx.Done():
			t.Fatal("first request burst did not fill the pool")
		}
	}
	close(release)
	waitBurst(first)
	if got := accepted.Load(); got != burst {
		t.Fatalf("first burst used %d sockets, want %d", got, burst)
	}

	waitBurst(startBurst())
	if got := accepted.Load(); got != burst {
		t.Fatalf("second burst opened %d additional sockets", got-burst)
	}
}
