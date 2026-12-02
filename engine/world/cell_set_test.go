package world_test

import (
	"context"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
)

func TestCellSetObserverAcrossTopologyChange(t *testing.T) {
	space := setup(t)
	split := func(westEdge float64) []partition.Cell {
		west, center, east := bounds, bounds, bounds
		west.Max.X, center.Min.X, center.Max.X, east.Min.X = westEdge, westEdge, 4, 4
		return []partition.Cell{{ID: "base", Bounds: west}, {ID: "center", Bounds: center}, {ID: "east", Bounds: east}}
	}
	selectRegion := func(snapshot world.Topology) interest.Region {
		layout, err := partition.NewFixed(snapshot.Bounds, snapshot.Cells)
		if err != nil {
			t.Fatal(err)
		}
		region, err := interest.CellSet(layout, "base", "east")
		if err != nil {
			t.Fatal(err)
		}
		return region
	}
	old := selectRegion(applyPlan(t, space, "three-cells", 1, split(-4)))
	spawnAt := func(x float64) foundation.EntityID {
		return spawn(t, space, entity.Spec{Kind: "unit", Position: foundation.Vec2{X: x}})
	}
	west, middle, east, hidden := spawnAt(-5), spawnAt(-4), spawnAt(4), spawnAt(5)
	observer := space.NewObserver()
	allow := func(view entity.View) bool { return view.ID != hidden }
	initial, err := observer.Pull(old, allow)
	if err != nil || len(initial.Changes) != 2 || initial.Changes[0].ID != west || initial.Changes[1].ID != east ||
		initial.Changes[0].Kind != interest.Enter || initial.Changes[1].Kind != interest.Enter {
		t.Fatalf("initial half-open, authorized selection: %+v, %v", initial, err)
	}
	updated := selectRegion(applyPlan(t, space, "expanded-west", 2, split(0)))
	for _, test := range []struct {
		region interest.Region
		want   []foundation.EntityID
	}{{old, []foundation.EntityID{west, east, hidden}}, {updated, []foundation.EntityID{west, middle, east, hidden}}} {
		views, err := space.Query(test.region)
		ids := make([]foundation.EntityID, len(views))
		for i, view := range views {
			ids[i] = view.ID
		}
		if err != nil || !slices.Equal(ids, test.want) {
			t.Fatalf("query across repartition: got %v, want %v: %v", ids, test.want, err)
		}
	}
	frame, err := observer.Pull(updated, allow)
	if err != nil || len(frame.Changes) != 1 || frame.Changes[0].ID != middle || frame.Changes[0].Kind != interest.Enter {
		t.Fatalf("updated observation selection: %+v, %v", frame, err)
	}
	if err := space.Apply(context.Background(), entity.Command{Target: west, Kind: entity.Move, Vector: foundation.Vec2{X: 1}}); err != nil {
		t.Fatal(err)
	}
	frame, err = observer.Pull(updated, allow)
	if err != nil || len(frame.Changes) != 1 || frame.Changes[0].ID != west || frame.Changes[0].Kind != interest.Leave {
		t.Fatalf("movement out of selection: %+v, %v", frame, err)
	}
}
