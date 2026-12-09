package authority

import (
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/protocol/mesh"
)

func BenchmarkCommittedCellCensusChurn(b *testing.B) {
	bounds := foundation.Bounds{Min: foundation.Vec2{X: -64, Y: -40}, Max: foundation.Vec2{X: 64, Y: 40}}
	west, east := bounds, bounds
	west.Max.X, east.Min.X = 0, 0
	top := topologySnapshot{Topology: mesh.Topology{
		Bounds: bounds, StickyOwnership: true,
		Assignments: []mesh.Assignment{{Cell: "west", Node: "west", Bounds: west}, {Cell: "east", Node: "east", Bounds: east}},
	}}
	index, err := spatial.NewTileIndex(bounds, 4)
	if err != nil {
		b.Fatal(err)
	}
	sample := &committedSpatialSample{index: index, topology: top, cellCensus: newCommittedCellCensus(top)}
	assignments := activeSpatialAssignments(top)
	const cohort = 1 << 14
	cached := make([]observedTileRecord, cohort)
	records := make([]Record, cohort)
	for i := range records {
		records[i] = Record{
			Authority: mesh.Authority{Entity: foundation.EntityID(i + 1), Cell: "west", Node: "west"},
			State:     entity.Snapshot{Spec: entity.Spec{Position: foundation.Vec2{X: -8, Y: float64(i%73) - 36}}},
		}
		if i%8 == 0 {
			records[i].Timers = []Timer{{ID: "first"}, {ID: "second"}}
		}
		cached[i], err = observedPlacement(sample, assignments, records[i], 0)
		if err != nil {
			b.Fatal(err)
		}
		sample.cellCensus.change(observedTileRecord{}, cached[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for i := range records {
			records[i].State.Position.X = -records[i].State.Position.X
			next, err := observedPlacement(sample, assignments, records[i], 0)
			if err != nil {
				b.Fatal(err)
			}
			sample.cellCensus.change(cached[i], next)
			cached[i] = next
		}
	}
}
