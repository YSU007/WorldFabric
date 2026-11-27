package meshnode

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/protocol/mesh"
)

func testMesh(tb testing.TB) (*Node, *Node, mesh.Config) {
	tb.Helper()
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -20, Y: -10}, Max: foundation.Vec2{X: 20, Y: 10}}
	config := mesh.Config{
		World: "world", Space: "space", Bounds: bounds,
		Assignments: []mesh.Assignment{
			{Cell: "a", Node: "a", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: 10}}},
			{Cell: "b", Node: "b", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: -10}, Max: bounds.Max}},
		},
		Secret: "test-internal", ClientToken: "test-client", ChunkSize: 4, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 32, HistoryLimit: 64, CacheLimit: 128, CacheMaxAge: time.Minute,
	}
	directory, err := meshdir.New(config.Assignments, config.Secret)
	if err != nil {
		tb.Fatal(err)
	}
	coordinator := httptest.NewServer(directory)
	tb.Cleanup(coordinator.Close)
	start := func(id foundation.NodeID) *Node {
		tb.Helper()
		server := httptest.NewUnstartedServer(http.NotFoundHandler())
		tb.Cleanup(server.Close)
		endpoint := "http://" + server.Listener.Addr().String()
		n, err := New(ctx, config, id, endpoint, coordinator.URL, nil)
		if err != nil {
			tb.Fatal(err)
		}
		server.Config.Handler = n.Handler()
		server.Start()
		return n
	}
	return start("a"), start("b"), config
}

func BenchmarkMeshPhase3(b *testing.B) {
	ctx := context.Background()
	a, east, config := testMesh(b)
	auth, err := east.Spawn(ctx, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: 5}})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := a.Query(ctx, config.Bounds); err != nil {
		b.Fatal(err)
	}
	b.Run("cached_region", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			views, err := a.Query(ctx, config.Bounds)
			if err != nil || len(views) != 1 || views[0].ID != auth.Entity {
				b.Fatalf("views=%+v err=%v", views, err)
			}
		}
	})
	b.Run("remote_move", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			if err := a.Apply(ctx, entity.Command{Target: auth.Entity, Kind: entity.Move,
				Vector: foundation.Vec2{X: float64(6 + i%2)}}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
