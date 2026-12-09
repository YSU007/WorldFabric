package mmo_test

import (
	"context"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/profile"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/profiles/mmo"
)

func BenchmarkLocalPlayerObserverCapture(b *testing.B) {
	ctx := context.Background()
	config := mmoConfig()
	config.AOIMaxEntities = 8
	runtime, err := world.New(world.Config{ID: "observer-density-bench", Spaces: []world.SpaceConfig{{
		ID: "map", Cell: "core", Bounds: config.Bounds, ChunkSize: 4, IndexSize: 2, TickInterval: config.TickInterval, EventLimit: 16,
	}}})
	if err != nil {
		b.Fatal(err)
	}
	space, _ := runtime.Space("map")
	local, err := profile.NewLocal(space, time.Now())
	if err != nil {
		b.Fatal(err)
	}
	game, err := mmo.New(local, config)
	if err != nil {
		b.Fatal(err)
	}
	id, err := game.Join(ctx, profile.JoinRequest{Name: "observer", Position: foundation.Vec2{X: -1}})
	if err != nil {
		b.Fatal(err)
	}
	projection, err := game.OpenPlayerObservation(ctx, id, nil)
	if err != nil {
		b.Fatal(err)
	}
	defer projection.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := projection.Capture(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
