package world

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

func TestTopologyEpochExhaustionDoesNotPublishPartialPlacement(t *testing.T) {
	ctx := context.Background()
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -10, Y: -10}, Max: foundation.Vec2{X: 10, Y: 10}}
	w, err := New(Config{ID: "world", Spaces: []SpaceConfig{{
		ID: "map", Cell: "base", Bounds: bounds, ChunkSize: 2, IndexSize: 2,
		GhostMargin: 2, TickInterval: time.Second, EventLimit: 8,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := w.Space("map")
	left, err := s.Spawn(ctx, entity.Spec{Kind: "left", Position: foundation.Vec2{X: -1}})
	if err != nil {
		t.Fatal(err)
	}
	right, err := s.Spawn(ctx, entity.Spec{Kind: "right", Position: foundation.Vec2{X: 1}})
	if err != nil {
		t.Fatal(err)
	}
	s.entities[right].epoch = math.MaxUint64
	west, east := bounds, bounds
	west.Max.X, east.Min.X = 0, 0
	plan := TopologyPlan{ID: "failed", ExpectedVersion: 1, Cells: []partition.Cell{
		{ID: "base", Bounds: west}, {ID: "east", Bounds: east},
	}}

	if _, err := s.ApplyTopology(ctx, plan); !errors.Is(err, ErrExhausted) {
		t.Fatalf("epoch-exhausted topology = %v", err)
	}
	if got := s.Topology(); got.Version != 1 || len(got.Cells) != 1 || got.Cells[0].ID != "base" {
		t.Fatalf("failed topology published geometry: %+v", got)
	}
	if got, ok := s.Owner(left); !ok || got.Cell != "base" || got.Epoch != 1 {
		t.Fatalf("failed topology published another entity's placement: %+v, %v", got, ok)
	}
	if got, ok := s.Owner(right); !ok || got.Cell != "base" || got.Epoch != math.MaxUint64 {
		t.Fatalf("failed topology lost authoritative entity: %+v, %v", got, ok)
	}
	if _, exists := w.cellOwners["east"]; exists {
		t.Fatal("failed topology claimed a cell ID")
	}
	if _, exists := s.topologyChanges[plan.ID]; exists {
		t.Fatal("failed topology stored a successful receipt")
	}
}
