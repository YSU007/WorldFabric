package world_test

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/world"
)

// This isolates the first scheduled move entering the index and the final
// scheduled move leaving it. It measures no browser or query workload.
func BenchmarkScheduledPositionMoverIndex(b *testing.B) {
	for _, index := range []struct {
		name    string
		enabled bool
	}{{"disabled", false}, {"enabled", true}} {
		b.Run(index.name, func(b *testing.B) {
			ctx := context.Background()
			cfg := config("map", "base")
			cfg.Mode, cfg.SpatialTileDepth = simulation.EventDriven, 4
			cfg.SpatialTilePlanMovers = index.enabled
			kernel, err := world.New(world.Config{ID: "benchmark-plan-movers", Spaces: []world.SpaceConfig{cfg}})
			if err != nil {
				b.Fatal(err)
			}
			space, _ := kernel.Space("map")
			actor, err := space.Spawn(ctx, entity.Spec{Kind: "marcher", Position: foundation.Vec2{X: -1, Y: 1}})
			if err != nil {
				b.Fatal(err)
			}
			command := entity.Command{Target: actor, Kind: entity.Move, Vector: foundation.Vec2{X: 1, Y: 1}}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				timer, err := space.Schedule(ctx, 1, command)
				if err != nil || !space.CancelEvent(timer) {
					b.Fatalf("schedule/cancel real move: %v", err)
				}
			}
			b.StopTimer()
			tiles, err := space.InspectSpatialTiles(ctx, world.SpatialTileRange{Width: 1, Height: 1})
			if err != nil || tiles.EntityCount != 1 {
				b.Fatalf("logical population changed: %+v %v", tiles, err)
			}
		})
	}
}
