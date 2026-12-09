package v1

import (
	"context"
	"errors"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestCommittedChunkGridRequiresExactPhysicalAlignment(t *testing.T) {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -32, Y: -16}, Max: foundation.Vec2{X: 32, Y: 48}}
	tests := []struct {
		name   string
		bounds foundation.Bounds
		size   float64
		depth  uint8
		want   bool
	}{
		{"negative offset", bounds, 8, 3, true},
		{"root Chunk", foundation.Bounds{Min: foundation.Vec2{X: -8}, Max: foundation.Vec2{Y: 8}}, 8, 1, true},
		{"depth too shallow", bounds, 8, 2, false},
		{"fractional binary size", bounds, 0.5, 8, true},
		{"nonbinary size", bounds, 0.1, 10, false},
		{"unequal span", foundation.Bounds{Min: bounds.Min, Max: foundation.Vec2{X: 32, Y: 56}}, 8, 4, false},
		{"misaligned origin", foundation.Bounds{Min: foundation.Vec2{X: -31, Y: -16}, Max: foundation.Vec2{X: 33, Y: 48}}, 8, 4, false},
		{"large offset", foundation.Bounds{
			Min: foundation.Vec2{X: (1 << 47) - 32, Y: -(1 << 47) - 32},
			Max: foundation.Vec2{X: (1 << 47) + 32, Y: -(1 << 47) + 32},
		}, 8, 4, true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := SupportsCommittedChunkPopulation(test.bounds, test.size, test.depth); got != test.want {
				t.Fatalf("supports Chunk population = %v, want %v", got, test.want)
			}
		})
	}
}

func TestReadCommittedChunksRejectsMismatchedGeometryAndScope(t *testing.T) {
	space := Space{ID: "map", Bounds: foundation.Bounds{
		Min: foundation.Vec2{X: -32, Y: -16}, Max: foundation.Vec2{X: 32, Y: 48},
	}, TopologyVersion: 5, ChunkSize: 8, SpatialTileDepth: 4}
	now := time.Now()
	tileBounds := foundation.Bounds{Min: foundation.Vec2{X: -16}, Max: foundation.Vec2{X: -8, Y: 8}}
	tilePage := SpatialTilePage{InstanceID: "runtime", WorldID: "world", SpaceID: "map", Level: 3,
		WorldBounds: space.Bounds, TopologyVersion: 5, Revision: 42, StorageCluster: 2, SampledAt: now,
		Consistency: TileConsistencyCommitted, Coverage: TileCoverageComplete, LogicalCount: 2,
		Sources: []SpatialTileSource{{InstanceID: "runtime", WorkerID: "east", Revision: 42, SampledAt: now}},
		Tiles:   []SpatialTile{{X: 2, Y: 2, Bounds: tileBounds, LogicalCount: 1}},
	}
	window := ChunkPopulationWindow{X: -2, Width: 1, Height: 1}
	read := func(ctx context.Context, q TileQuery) (SpatialTilePage, error) {
		if q != (TileQuery{World: "world", Space: "map", Level: 3, X: 2, Y: 2, Width: 1, Height: 1, Committed: true}) {
			t.Errorf("unexpected tile query: %+v", q)
		}
		return tilePage, ctx.Err()
	}
	got, err := ReadCommittedChunkPopulations(context.Background(), "world", space, "runtime", window, read)
	if err != nil || got.StorageCluster != 2 || got.StorageRevision != 42 || len(got.Chunks) != 1 ||
		got.Chunks[0] != (ChunkPopulationWindowRow{X: -2, Bounds: tileBounds, LogicalCount: 1}) {
		t.Fatalf("invalid committed chunk projection: %+v %v", got, err)
	}
	if _, err := ReadCommittedChunkPopulations(context.Background(), "world", space, "old", window, read); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("incarnation mismatch: %v", err)
	}
	tilePage.Tiles[0].Bounds.Max.X = -9
	if _, err := ReadCommittedChunkPopulations(context.Background(), "world", space, "runtime", window, read); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("inexact tile boundary: %v", err)
	}
	window.X = -5
	if _, err := ReadCommittedChunkPopulations(context.Background(), "world", space, "runtime", window, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("off-world window: %v", err)
	}
}
