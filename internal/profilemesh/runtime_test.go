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
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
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

func TestQueryFiltersPolygonFromMeshCandidates(t *testing.T) {
	region, err := interest.Polygon([]foundation.Vec2{{}, {X: 6}, {Y: 6}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var bounds foundation.Bounds
		if err := mesh.Decode(w, r, &bounds); err != nil || bounds != region.Bounds() {
			t.Errorf("unexpected candidate bounds %+v: %v", bounds, err)
		}
		mesh.WriteJSON(w, http.StatusOK, []entity.View{
			{ID: 1, Position: foundation.Vec2{X: 4, Y: 4}},
			{ID: 2, Position: foundation.Vec2{X: 3, Y: 3}},
			{ID: 3, Position: foundation.Vec2{X: 2, Y: 2}},
		})
	}))
	defer server.Close()
	runtime, err := New(mesh.Config{Secret: "peer", ClientToken: "trusted"}, []string{server.URL}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	views, err := runtime.Query(context.Background(), region)
	if err != nil || len(views) != 2 || views[0].ID != 2 || views[1].ID != 3 {
		t.Fatalf("polygon views = %+v, %v", views, err)
	}
}
