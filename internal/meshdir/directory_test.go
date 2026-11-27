package meshdir

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

const testSecret = "test-internal-secret"

func directoryFixture(t *testing.T) (*Directory, *Client) {
	t.Helper()
	directory, err := New([]mesh.Assignment{{Cell: "left", Node: "a"}, {Cell: "right", Node: "b"}}, testSecret)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(directory)
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, testSecret, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	return directory, client
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func requireIs(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func TestDirectoryIncarnationIsolation(t *testing.T) {
	_, client := directoryFixture(t)
	ctx := context.Background()
	first := mesh.Member{Cell: "left", Node: "a", Endpoint: "http://127.0.0.1:8001", Incarnation: "a-1"}
	second := mesh.Member{Cell: "left", Node: "a", Endpoint: "http://127.0.0.1:8002", Incarnation: "a-2"}
	peer := mesh.Member{Cell: "right", Node: "b", Endpoint: "http://127.0.0.1:8003", Incarnation: "b-1"}
	firstID := mesh.Identity{Node: first.Node, Incarnation: first.Incarnation}
	secondID := mesh.Identity{Node: second.Node, Incarnation: second.Incarnation}
	peerID := mesh.Identity{Node: peer.Node, Incarnation: peer.Incarnation}

	requireNoError(t, client.Register(ctx, peer))
	badAssignment := first
	badAssignment.Cell = peer.Cell
	requireIs(t, client.Register(ctx, badAssignment), ErrConflict)
	requireNoError(t, client.Register(ctx, first))
	retry := first
	retry.Endpoint += "/"
	requireNoError(t, client.Register(ctx, retry))
	retry.Endpoint = second.Endpoint
	requireIs(t, client.Register(ctx, retry), ErrConflict)

	members, err := client.Members(ctx)
	requireNoError(t, err)
	if len(members) != 2 || members[0] != first || members[1] != peer {
		t.Fatalf("unexpected sorted members %v", members)
	}
	old, err := client.Allocate(ctx, firstID)
	requireNoError(t, err)
	if old != (mesh.Authority{Entity: 1, Node: first.Node, Cell: first.Cell, Epoch: 1, Incarnation: first.Incarnation, Endpoint: first.Endpoint}) {
		t.Fatalf("unexpected authority %+v", old)
	}
	current, err := client.Resolve(ctx, old.Entity)
	if err != nil || current != old {
		t.Fatalf("resolve = (%+v, %v), want %+v", current, err, old)
	}

	requireNoError(t, client.Register(ctx, second))
	requireNoError(t, client.Unregister(ctx, firstID))
	requireIs(t, client.Register(ctx, first), ErrConflict)
	_, err = client.Allocate(ctx, firstID)
	requireIs(t, err, ErrUnavailable)
	_, err = client.Resolve(ctx, old.Entity)
	requireIs(t, err, ErrUnavailable)
	requireIs(t, client.Release(ctx, firstID, old.Entity), ErrUnavailable)
	requireIs(t, client.Release(ctx, secondID, old.Entity), ErrConflict)
	_, err = client.Resolve(ctx, old.Entity)
	requireIs(t, err, ErrUnavailable)

	newAuthority, err := client.Allocate(ctx, secondID)
	requireNoError(t, err)
	if newAuthority.Entity <= old.Entity || newAuthority.Endpoint != second.Endpoint {
		t.Fatalf("new process received incorrect authority %+v", newAuthority)
	}
	requireIs(t, client.Release(ctx, peerID, newAuthority.Entity), ErrConflict)
	requireNoError(t, client.Release(ctx, secondID, newAuthority.Entity))
	requireNoError(t, client.Release(ctx, secondID, newAuthority.Entity))
	_, err = client.Resolve(ctx, newAuthority.Entity)
	requireIs(t, err, ErrNotFound)
	next, err := client.Allocate(ctx, secondID)
	requireNoError(t, err)
	if next.Entity <= newAuthority.Entity {
		t.Fatalf("released ID reused: %+v", next)
	}

	requireNoError(t, client.Unregister(ctx, secondID))
	requireNoError(t, client.Unregister(ctx, secondID))
	_, err = client.Resolve(ctx, next.Entity)
	requireIs(t, err, ErrUnavailable)
	requireIs(t, client.Register(ctx, second), ErrConflict)
}

func TestDirectoryConcurrentAllocations(t *testing.T) {
	directory, _ := directoryFixture(t)
	member := mesh.Member{Cell: "left", Node: "a", Endpoint: "http://127.0.0.1:8001", Incarnation: "a-1"}
	requireNoError(t, directory.register(member))
	identity := mesh.Identity{Node: member.Node, Incarnation: member.Incarnation}

	const workers = 12
	const perWorker = 8
	allocated := make(chan foundation.EntityID, workers*perWorker)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perWorker {
				authority, err := directory.allocate(identity)
				if err != nil {
					t.Error(err)
					return
				}
				allocated <- authority.Entity
			}
		}()
	}
	wg.Wait()
	close(allocated)

	seen := make(map[foundation.EntityID]struct{}, workers*perWorker)
	for id := range allocated {
		if _, duplicated := seen[id]; duplicated {
			t.Errorf("duplicate entity allocation %d", id)
		}
		seen[id] = struct{}{}
	}
	for value := range workers * perWorker {
		if _, found := seen[foundation.EntityID(value+1)]; !found {
			t.Errorf("missing monotonic entity allocation %d", value+1)
		}
	}
}

func TestDirectoryHTTPChecks(t *testing.T) {
	directory, _ := directoryFixture(t)
	for _, tc := range []struct {
		name, method, path, authorization, body string
		status                                  int
	}{
		{name: "health", method: http.MethodGet, path: healthPath, status: http.StatusOK},
		{name: "missing token", method: http.MethodPost, path: membersPath, status: http.StatusUnauthorized},
		{name: "wrong token", method: http.MethodPost, path: membersPath, authorization: "Bearer client-token", status: http.StatusUnauthorized},
		{name: "wrong method", method: http.MethodGet, path: membersPath, authorization: "Bearer " + testSecret, status: http.StatusMethodNotAllowed},
		{name: "extra field", method: http.MethodPost, path: resolvePath, authorization: "Bearer " + testSecret, body: `{"entity":1,"unknown":1}`, status: http.StatusBadRequest},
		{name: "multiple objects", method: http.MethodPost, path: resolvePath, authorization: "Bearer " + testSecret, body: `{"entity":1} {}`, status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			request.Header.Set("Authorization", tc.authorization)
			response := httptest.NewRecorder()
			directory.ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("HTTP status = %d, want %d", response.Code, tc.status)
			}
			if tc.status == http.StatusUnauthorized && response.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatal("missing authentication challenge")
			}
		})
	}
}

func TestClientRejectsRedirects(t *testing.T) {
	var delivered atomic.Bool
	destination := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		delivered.Store(true)
	}))
	t.Cleanup(destination.Close)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirect.Close)
	client, err := NewClient(redirect.URL, testSecret, redirect.Client())
	requireNoError(t, err)

	_, err = client.Members(context.Background())
	var remote *mesh.HTTPError
	if !errors.As(err, &remote) || remote.Status != http.StatusTemporaryRedirect {
		t.Fatalf("redirect error = %v", err)
	}
	if delivered.Load() {
		t.Fatal("directory request followed a redirect")
	}
}

func TestClientRemainsBounded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.CopyN(w, strings.NewReader(strings.Repeat(" ", mesh.MaxBody+1)), mesh.MaxBody+1)
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, testSecret, server.Client())
	requireNoError(t, err)
	if _, err := client.Members(context.Background()); err == nil || !strings.Contains(err.Error(), "decoding limits") {
		t.Fatalf("unbounded or unexpected error: %v", err)
	}
}
