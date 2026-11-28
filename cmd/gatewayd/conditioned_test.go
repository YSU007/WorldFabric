package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/protocol/mesh"
)

func TestConditionedGatewayFlagRejectsConfiguredMemoryMesh(t *testing.T) {
	t.Setenv("DWE_JOIN_RECOVERY_SECRET", "")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	bounds := foundation.Bounds{Max: foundation.Vec2{X: 32, Y: 32}}
	config := mesh.Config{World: "world", Space: "space", Bounds: bounds,
		Assignments: []mesh.Assignment{{Cell: "one", Node: "one", Bounds: bounds}},
		Secret:      "fixture-internal", ClientToken: "fixture-client", ChunkSize: 4, IndexSize: 2,
		TickInterval: time.Second, EventLimit: 32, HistoryLimit: 64, CacheLimit: 128, CacheMaxAge: time.Minute}
	path := filepath.Join(t.TempDir(), "mesh.json")
	data, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"-mesh", path, "-worlds", "http://127.0.0.1:1", "-listen", "127.0.0.1:0",
		"-join-token", "fixture", "-require-conditioned-strikes"}); !errors.Is(err, profile.ErrConditionedUnsupported) {
		t.Fatalf("strict gateway attached to a configured memory Mesh: %v", err)
	}
}
