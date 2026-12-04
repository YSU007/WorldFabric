package local_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/management/local"
	v1 "distributed_world_engine/management/v1"
)

func TestExpandedViewportUsesOneRuntimeTickAndKeepsNormalPagesBounded(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 8, Y: 8}}
	kernel, err := world.New(world.Config{ID: "viewport-world", Spaces: []world.SpaceConfig{{
		ID: "viewport-space", Cell: "cell", Bounds: bounds, ChunkSize: 2, IndexSize: 1,
		TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("viewport-space")
	ids := make([]foundation.EntityID, 0, v1.MaxViewport+1)
	for i := 0; i <= v1.MaxViewport; i++ {
		id, err := space.Spawn(ctx, entity.Spec{
			Kind: "mover", Position: foundation.Vec2{X: 1, Y: 1},
			Velocity: foundation.Vec2{X: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	backend, err := local.New(kernel, "test")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	client, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	caps, err := client.Capabilities(ctx)
	if err != nil || !slices.Contains(caps.Queries, v1.ViewportQuery) {
		t.Fatalf("expanded viewport capability missing: %v, %v", caps.Queries, err)
	}
	query := v1.Query{World: caps.WorldID, Space: "viewport-space", Bounds: bounds, Limit: v1.MaxViewport}
	if _, err := client.Snapshot(ctx, query); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("ordinary page exceeded its original limit: %v", err)
	}
	if _, err := space.Step(ctx); err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.Viewport(ctx, query)
	if err != nil || len(snapshot.Entities) != v1.MaxViewport || snapshot.Next != ids[v1.MaxViewport-1] ||
		snapshot.Tick == nil || *snapshot.Tick != 1 || snapshot.TotalEntities == nil || *snapshot.TotalEntities != len(ids) {
		t.Fatalf("invalid viewport snapshot: entities=%d cursor=%d tick=%v total=%v error=%v",
			len(snapshot.Entities), snapshot.Next, snapshot.Tick, snapshot.TotalEntities, err)
	}
	for i, actual := range snapshot.Entities {
		if actual.ID != ids[i] || actual.Position.X != 2 || actual.AuthorityCell != "cell" {
			t.Fatalf("mixed runtime samples at entity %v: %+v", ids[i], actual)
		}
	}
	query.After = snapshot.Next
	if _, err := client.Viewport(ctx, query); !errors.Is(err, v1.ErrBadQuery) {
		t.Fatalf("expanded viewport accepted pagination: %v", err)
	}
}

func TestWideViewportCapturesOneTickAndPreservesLegacyBounds(t *testing.T) {
	ctx := context.Background()
	const side = 128
	bounds := foundation.Bounds{Max: foundation.Vec2{X: side, Y: side}}
	kernel, err := world.New(world.Config{ID: "wide-world", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "only", Bounds: bounds, ChunkSize: 8, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := kernel.Space("space")
	for index := range v1.MaxWideViewport + 1 {
		_, err := space.Spawn(ctx, entity.Spec{Kind: "actor",
			Position: foundation.Vec2{X: float64(index%side) + 0.5, Y: float64(index/side) + 0.5}})
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := space.Step(ctx); err != nil {
		t.Fatal(err)
	}
	backend, err := local.New(kernel, "")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	api, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	capabilities, err := api.Capabilities(ctx)
	if err != nil || !slices.Contains(capabilities.Queries, v1.WideViewportQuery) {
		t.Fatalf("wide viewport capability is unavailable: %+v %v", capabilities, err)
	}
	query := v1.Query{World: capabilities.WorldID, Space: "space", Bounds: bounds, Limit: v1.MaxWideViewport}
	wide, err := api.WithInstance(capabilities.InstanceID).WideViewport(ctx, query)
	if err != nil || len(wide.Entities) != query.Limit || wide.Next != v1.MaxWideViewport || wide.TotalEntities == nil ||
		*wide.TotalEntities != v1.MaxWideViewport+1 || wide.Tick == nil || *wide.Tick != 1 ||
		wide.SimTimeNS == nil || *wide.SimTimeNS != foundation.SimTime(time.Second) || wide.TopologyVersion != 1 {
		t.Fatalf("invalid atomically captured viewport: entities %d, next %v, tick %v, err %v", len(wide.Entities), wide.Next, wide.Tick, err)
	}
	for i, item := range wide.Entities {
		expected := foundation.Vec2{X: float64(i%side) + 0.5, Y: float64(i/side) + 0.5}
		if item.ID != foundation.EntityID(i+1) || item.Position != expected || item.SpatialCell != "only" || item.AuthorityCell != "only" {
			t.Fatalf("entity %d does not match Runtime placement: %+v", i, item)
		}
	}
	if _, err := api.WithInstance("other-instance").WideViewport(ctx, query); !errors.Is(err, v1.ErrUnavailable) {
		t.Fatalf("accepted a baseline from a different instance: %v", err)
	}
	query.Limit = v1.MaxViewport
	if _, err := api.Viewport(ctx, query); !errors.Is(err, v1.ErrBudget) {
		t.Fatalf("the legacy viewport budget changed: %v", err)
	}
	query.Bounds = foundation.Bounds{Max: foundation.Vec2{X: side, Y: 4}}
	small, err := api.Viewport(ctx, query)
	if err != nil || len(small.Entities) != 512 || small.Next != 0 {
		t.Fatalf("the standard viewport no longer returns a bounded complete sample: %v %v", len(small.Entities), err)
	}
}

// BenchmarkWideViewport measures the actual HTTP client and Runtime capture.
// The current view holds exactly 10,000 of the 100,000 authoritative entities.
func BenchmarkWideViewport(b *testing.B) {
	ctx := context.Background()
	worldBounds := foundation.Bounds{Max: foundation.Vec2{X: 512, Y: 512}}
	kernel, err := world.New(world.Config{ID: "wide-bench", Spaces: []world.SpaceConfig{{
		ID: "space", Cell: "only", Bounds: worldBounds, ChunkSize: 8, IndexSize: 4,
		TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		b.Fatal(err)
	}
	space, _ := kernel.Space("space")
	for index := range 100_000 {
		position := foundation.Vec2{X: float64(index%100) + 0.5, Y: float64(index/100) + 0.5}
		if index >= 10_000 {
			hidden := index - 10_000
			position = foundation.Vec2{X: 192.5 + float64(hidden%300), Y: 192.5 + float64(hidden/300)}
		}
		if _, err := space.Spawn(ctx, entity.Spec{Kind: "actor", Position: position}); err != nil {
			b.Fatal(err)
		}
	}
	backend, err := local.New(kernel, "")
	if err != nil {
		b.Fatal(err)
	}
	server := httptest.NewServer(v1.Handler(backend))
	defer server.Close()
	api, err := v1.NewClient(server.URL, server.Client())
	if err != nil {
		b.Fatal(err)
	}
	query := v1.Query{World: kernel.ID(), Space: "space", Limit: v1.MaxViewport}
	query.Bounds.Max = foundation.Vec2{X: 100, Y: 10}
	for _, test := range []struct {
		name  string
		read  func(context.Context, v1.Query) (v1.Snapshot, error)
		query v1.Query
		count int
	}{
		{"legacy-1000", api.Viewport, query, 1_000},
		{"wide-1000", api.WideViewport, query, 1_000},
		{"wide-10000", api.WideViewport, v1.Query{World: query.World, Space: query.Space, Limit: v1.MaxWideViewport,
			Bounds: foundation.Bounds{Max: foundation.Vec2{X: 100, Y: 100}}}, 10_000},
	} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				snapshot, err := test.read(ctx, test.query)
				if err != nil || len(snapshot.Entities) != test.count || snapshot.Next != 0 ||
					snapshot.TotalEntities == nil || *snapshot.TotalEntities != 100_000 {
					b.Fatalf("HTTP sample verification failed: %d %v", len(snapshot.Entities), err)
				}
			}
		})
	}
}
