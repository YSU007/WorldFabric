package world_test

import (
	"context"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
)

func BenchmarkLocalCellHandoff(b *testing.B) {
	c := config("map", "")
	c.GhostMargin = 4
	c.Cells = []partition.Cell{
		{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
		{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
	}
	w, err := world.New(world.Config{ID: "test", Spaces: []world.SpaceConfig{c}})
	if err != nil {
		b.Fatal(err)
	}
	s, _ := w.Space("map")
	id := spawn(b, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: -1}})
	ctx := context.Background()
	positions := [2]foundation.Vec2{{X: 1}, {X: -1}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		if err := s.Apply(ctx, entity.Command{Target: id, Kind: entity.Move, Vector: positions[i%len(positions)]}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	owner, ok := s.Owner(id)
	if !ok || owner.Epoch != foundation.Epoch(b.N)+1 {
		b.Fatal(owner)
	}
}

func BenchmarkBoundaryGhostQuery(b *testing.B) {
	c := config("map", "")
	c.GhostMargin = 8
	c.Cells = []partition.Cell{
		{ID: "west", Bounds: foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{Y: bounds.Max.Y}}},
		{ID: "east", Bounds: foundation.Bounds{Min: foundation.Vec2{Y: bounds.Min.Y}, Max: bounds.Max}},
	}
	w, err := world.New(world.Config{ID: "test", Spaces: []world.SpaceConfig{c}})
	if err != nil {
		b.Fatal(err)
	}
	s, _ := w.Space("map")
	area, err := interest.Rectangle(foundation.Bounds{Min: foundation.Vec2{X: -4, Y: -8}, Max: foundation.Vec2{X: 4, Y: 8}})
	if err != nil {
		b.Fatal(err)
	}
	const count = 128
	for i := range count {
		spawn(b, s, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: float64(i%8) - 4, Y: float64(i/8) - 8}})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		views, err := s.QueryCell("west", area)
		if err != nil || len(views) != count {
			b.Fatalf("views=%d err=%v", len(views), err)
		}
	}
}
