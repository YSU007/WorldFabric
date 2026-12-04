package local_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/localhttp"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestManagementPinsLoopbackReadsAcrossRuntimeReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 16, Y: 16}}
	newRuntime := func(x float64) http.Handler {
		kernel, err := world.New(world.Config{ID: "same-world", CaptureLifecycle: true, Spaces: []world.SpaceConfig{{
			ID: "same-space", Cell: "only", Bounds: bounds, ChunkSize: 4, IndexSize: 2,
			TickInterval: time.Second, EventLimit: 8,
		}}})
		if err != nil {
			t.Fatal(err)
		}
		space, _ := kernel.Space("same-space")
		if err := space.SpawnAssigned(ctx, 7, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: x, Y: 1}}); err != nil {
			t.Fatal(err)
		}
		backend, err := local.New(kernel, "test")
		if err != nil {
			t.Fatal(err)
		}
		return localhttp.Guard(v1.Handler(backend))
	}
	var published atomic.Pointer[http.Handler]
	before, after := newRuntime(2), newRuntime(9)
	published.Store(&before)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(*published.Load()).ServeHTTP(w, r)
	}))
	defer server.Close()
	api, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	original, err := api.Capabilities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pinned := api.WithInstance(original.InstanceID)
	query := v1.Query{World: "same-world", Space: "same-space", Bounds: bounds, Limit: 4}
	events := v1.EventQuery{World: query.World, Space: query.Space, Worker: "local"}
	sample, err := pinned.Snapshot(ctx, query)
	if err != nil || sample.InstanceID != original.InstanceID || len(sample.Entities) != 1 || sample.Entities[0].Position.X != 2 {
		t.Fatalf("pinned Runtime did not return its own entity: %+v %v", sample, err)
	}
	published.Store(&after)
	replacement, err := api.Capabilities(ctx)
	if err != nil || replacement.WorldID != original.WorldID || replacement.InstanceID == original.InstanceID {
		t.Fatalf("fixture did not replace the Runtime: %+v %v", replacement, err)
	}
	if state, err := api.WithInstance(replacement.InstanceID).Entity(ctx, query.World, query.Space, 7); err != nil || state.Position.X != 9 {
		t.Fatalf("fresh identity did not observe the replacement entity: %+v %v", state, err)
	}
	for _, route := range []struct {
		name string
		read func() error
	}{
		{"snapshot", func() error { _, err := pinned.Snapshot(ctx, query); return err }},
		{"viewport", func() error { _, err := pinned.Viewport(ctx, query); return err }},
		{"detail", func() error { _, err := pinned.Entity(ctx, query.World, query.Space, 7); return err }},
		{"diagnostics", func() error { _, err := pinned.Diagnostics(ctx, query.World, query.Space); return err }},
		{"events", func() error { _, err := pinned.Events(ctx, events); return err }},
		{"watch", func() error {
			return pinned.WatchEvents(ctx, events, func(v1.EventPage) error {
				return errors.New("received replacement stream")
			})
		}},
	} {
		t.Run(route.name, func(t *testing.T) {
			if err := route.read(); !errors.Is(err, v1.ErrUnavailable) {
				t.Fatalf("stale pin was accepted: %v", err)
			}
		})
	}
	for _, route := range []struct {
		path string
		code int
	}{
		{"/observe?world=same-world&space=same-space&bounds=0,0,16,16&instance=" + url.QueryEscape(original.InstanceID), http.StatusServiceUnavailable},
		{"/entity/7?world=same-world&space=same-space&instance=x&%69nstance=y", http.StatusBadRequest},
	} {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+v1.Prefix+route.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := server.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != route.code {
			t.Fatalf("route %s: got %d, want %d", route.path, response.StatusCode, route.code)
		}
	}
}
