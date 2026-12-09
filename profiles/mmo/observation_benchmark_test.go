package mmo_test

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

func BenchmarkMMOPlayerObservation(b *testing.B) {
	ctx := context.Background()
	cfg := mmoConfig()
	cfg.Visibility = nil
	cfg.AOIRadius, cfg.AOIHysteresis, cfg.AOIMaxEntities = 14, 2, 48
	_, local := localWorld(b, cfg.TickInterval)
	game := createGame(b, local, cfg)
	actor := join(b, game, "observer", foundation.Vec2{})
	for y := -16; y < 16; y++ {
		for x := -16; x < 16; x++ {
			addNPC(b, game, "benchmark NPC", foundation.Vec2{X: float64(x), Y: float64(y)})
		}
	}
	frame, err := game.OpenObservationFrame(ctx)
	if err != nil {
		b.Fatal(err)
	}
	for _, measurement := range []struct {
		name    string
		observe func(context.Context, foundation.EntityID, map[foundation.EntityID]struct{}) ([]entity.View, error)
	}{
		{"direct", game.Observe},
		{"sharedFrame", frame.Observe},
	} {
		b.Run(measurement.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				views, err := measurement.observe(ctx, actor, nil)
				if err != nil || len(views) != cfg.AOIMaxEntities {
					b.Fatalf("observed %d entities: %v", len(views), err)
				}
			}
		})
	}
}
