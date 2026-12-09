package authority

import (
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

func TestSpatialOwnershipDifferencesMoveAndRetire(t *testing.T) {
	index, err := spatial.NewTileIndex(foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -8}, Max: foundation.Vec2{X: 16, Y: 8}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	sample := &committedSpatialSample{
		index: index,
		cellCensus: &committedCellCensus{counts: []CommittedCellPopulation{
			{}, {Cell: "west", Worker: "west"}, {Cell: "east", Worker: "east"}, {Cell: "east-other", Worker: "east"},
		}},
	}
	first := observedTileRecord{node: "west", authorityOrdinal: 1, spatialOrdinal: 2, tile: index.Leaf(foundation.Vec2{X: 3, Y: -2})}
	pair := spatialOwnershipDifference{authority: "west", spatialWorker: "east"}
	sample.updateSpatialDifference(observedTileRecord{}, first)
	counter := sample.spatialDifferences[pair]
	if counter == nil || counter.Count() != 1 {
		t.Fatalf("sticky divergence was not counted: %v", sample.spatialDifferences)
	}
	next := first
	next.tile = index.Leaf(foundation.Vec2{X: 10, Y: -2})
	next.spatialOrdinal = 3
	sample.updateSpatialDifference(first, next)
	eastInner := spatial.TileRange{Level: 2, X: 2, Y: 1, Width: 1, Height: 1}
	eastOuter := spatial.TileRange{Level: 2, X: 3, Y: 1, Width: 1, Height: 1}
	if counter.CountRange(eastInner) != 0 || counter.CountRange(eastOuter) != 1 || counter.Count() != 1 {
		t.Fatal("moving across leaves must retain exactly one correction")
	}

	handoff := next
	handoff.node, handoff.authorityOrdinal = "east", 2
	sample.updateSpatialDifference(next, handoff)
	if len(sample.spatialDifferences) != 0 {
		t.Fatalf("handoff must remove the correction instead of retaining an empty index: %v", sample.spatialDifferences)
	}
	sample.updateSpatialDifference(handoff, observedTileRecord{})
	if len(sample.spatialDifferences) != 0 {
		t.Fatal("ordinary deletion must not allocate a correction")
	}
}

func TestWeightedRegionalTimerLocationsMoveAndClear(t *testing.T) {
	index, err := spatial.NewTileIndex(foundation.Bounds{Min: foundation.Vec2{X: -16, Y: -8}, Max: foundation.Vec2{X: 16, Y: 8}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	sample := &committedSpatialSample{index: index}
	westTile := index.Leaf(foundation.Vec2{X: -3, Y: -2})
	eastTile := index.Leaf(foundation.Vec2{X: 3, Y: -2})
	west := spatial.TileRange{Level: 2, X: 0, Y: 0, Width: 2, Height: 4}
	east := spatial.TileRange{Level: 2, X: 2, Y: 0, Width: 2, Height: 4}
	first := observedTileRecord{tile: westTile, persistentTimers: 3}
	neighbor := observedTileRecord{tile: westTile, persistentTimers: 2}
	sample.updateTimerLocations(observedTileRecord{}, first)
	sample.updateTimerLocations(observedTileRecord{}, neighbor)
	if sample.timerLocations.CountRange(west) != 5 || sample.timerLocations.Count() != 5 {
		t.Fatal("timer census must represent all pending timers on both targets")
	}
	next := observedTileRecord{tile: eastTile, persistentTimers: 2}
	sample.updateTimerLocations(first, next)
	if sample.timerLocations.CountRange(west) != 2 || sample.timerLocations.CountRange(east) != 2 || sample.timerLocations.Count() != 4 {
		t.Fatal("a settled timer must be removed and remaining timers must follow the target")
	}
	sample.updateTimerLocations(next, observedTileRecord{})
	sample.updateTimerLocations(neighbor, observedTileRecord{})
	if sample.timerLocations.Count() != 0 || sample.timerLocations.ActiveTiles() != 0 {
		t.Fatal("settlement and removal must release all empty timer tiles")
	}
}
