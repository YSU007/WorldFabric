package profilemesh

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

func TestIdempotentCommandRefreshesStaleRoute(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(body), "stable-input") {
			t.Error("retry changed the command ID")
		}
		if attempts.Add(1) == 1 {
			mesh.WriteError(w, http.StatusConflict, "authority_migrating", "test handoff")
			return
		}
		mesh.WriteJSON(w, http.StatusOK, mesh.Empty{})
	}))
	defer server.Close()
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Apply(context.Background(), "stable-input", entity.Command{Target: 1, Kind: entity.SetVelocity}); err != nil ||
		attempts.Load() != 2 {
		t.Fatalf("route refresh got %d attempts, error %v", attempts.Load(), err)
	}
}

func TestOperationConflictIsReturnedWithoutRoutingRetry(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		mesh.WriteError(w, http.StatusConflict, "operation_conflict", "ID reused with a different request")
	}))
	defer server.Close()
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Apply(context.Background(), "reused", entity.Command{Target: 1, Kind: entity.SetVelocity}); !errors.Is(err, profile.ErrConflict) ||
		attempts.Load() != 1 {
		t.Fatalf("operation collision got %d attempts, error %v", attempts.Load(), err)
	}
}
