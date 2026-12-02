package meshnode

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/meshdir"
	"distributed_world_engine/protocol/mesh"
)

func TestDirectoryWorkerUsesCellStepAndOwnsCadenceConfig(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10}}
	conf := mesh.Config{
		World: "world", Space: "field", Bounds: bounds,
		Assignments: []mesh.Assignment{{Cell: "fast", Node: "worker", Bounds: bounds}},
		Secret:      "peer-secret", ClientToken: "client-secret", ChunkSize: 1, IndexSize: 1,
		TickInterval: time.Second, EventLimit: 4, HistoryLimit: 4, CacheLimit: 4, CacheMaxAge: time.Second,
		CellCadences: map[foundation.CellID]mesh.CellCadence{"fast": {TickInterval: 125 * time.Millisecond}},
	}
	directory, err := meshdir.New(conf.Assignments, conf.Secret)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(directory)
	defer server.Close()
	node, err := New(ctx, conf, "worker", "http://127.0.0.1:8081", server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close(ctx)

	delete(conf.CellCadences, "fast")
	created, err := node.Spawn(ctx, entity.Spec{Kind: "mover", Velocity: foundation.Vec2{X: 8}})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.tick(ctx); err != nil {
		t.Fatal(err)
	}
	view, found := node.space.Snapshot(created.Entity)
	if !found || view.Position != (foundation.Vec2{X: 1}) {
		t.Fatalf("directory Worker did not integrate the Cell's 125 ms step: %+v", view)
	}
	if tick, now := node.space.Time(); tick != 1 || now != foundation.SimTime(125*time.Millisecond) {
		t.Fatalf("local clock after one Cell step = %d/%v", tick, now)
	}
	var metrics strings.Builder
	node.WriteMetrics(&metrics)
	if !strings.Contains(metrics.String(), "dwe_world_configured_cadence_seconds{lane=\"tick\"} 0.125\n") ||
		strings.Contains(metrics.String(), "dwe_world_configured_cadence_seconds{lane=\"event_poll\"}") {
		t.Fatalf("wrong metrics for the combined cadence:\n%s", metrics.String())
	}

	conf.SimulationMode = simulation.Hybrid
	conf.CellCadences["fast"] = mesh.CellCadence{
		TickInterval: 125 * time.Millisecond, HybridEventInterval: 40 * time.Millisecond,
	}
	if _, err := New(ctx, conf, "worker", "http://127.0.0.1:8081", server.URL, nil); !errors.Is(err, ErrPersistentMode) {
		t.Fatalf("independent event cadence without an authority store: %v", err)
	}
}
