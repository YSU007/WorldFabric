package v1

import (
	"errors"
	"slices"
	"testing"
	"time"

	"distributed_world_engine/engine/foundation"
)

func TestMergeFixedWorkerTilesRejectsDuplicateAndForeignSamples(t *testing.T) {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -1, Y: -1}, Max: foundation.Vec2{X: 1, Y: 1}}
	q := TileQuery{World: "world", Space: "space", Width: 1, Height: 1}
	space := Space{ID: q.Space, Bounds: bounds, TopologyVersion: 1, Cells: []Cell{{Worker: "west"}, {Worker: "east"}}}
	sampled := time.Unix(10, 0).UTC()
	west := SpatialTilePage{InstanceID: "west-boot", WorldID: q.World, SpaceID: q.Space, WorldBounds: bounds, TopologyVersion: 1,
		Revision: 3, SampledAt: sampled, Coverage: TileCoverageWorker, Consistency: TileConsistencyPublication, ProjectedCount: 2,
		Tiles:   []SpatialTile{{ProjectedCount: 2, Bounds: bounds}},
		Sources: []SpatialTileSource{{WorkerID: "west", InstanceID: "west-boot", Revision: 3, SampledAt: sampled}}}
	page, err := MergeFixedWorkerTiles(q, "cluster", space, []SpatialTilePage{west})
	if err != nil || page.LogicalCount != 2 || page.Coverage != TileCoveragePartial ||
		!slices.Equal(page.MissingWorkers, []foundation.NodeID{"east"}) {
		t.Fatalf("partial page = %+v, %v", page, err)
	}
	if result, err := MergeFixedWorkerTiles(q, "cluster", space, []SpatialTilePage{west, west}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("accepted duplicate Worker as another owner: %+v %v", result, err)
	}
	foreign := west
	foreign.WorldID = "other-world"
	if _, err := MergeFixedWorkerTiles(q, "cluster", space, []SpatialTilePage{foreign}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("accepted a foreign World sample: %v", err)
	}
}
