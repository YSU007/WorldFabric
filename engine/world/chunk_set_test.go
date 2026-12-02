package world_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
)

func TestChunkSetFollowsStableCoordinatesAcrossCellSplit(t *testing.T) {
	cfg := config("map", "cell")
	cfg.GhostMargin = 10
	w, err := world.New(world.Config{ID: "earth", Spaces: []world.SpaceConfig{cfg}})
	if err != nil {
		t.Fatal(err)
	}
	space, _ := w.Space(cfg.ID)
	position := func(x, y float64) foundation.Vec2 { return foundation.Vec2{X: x, Y: y} }
	coords := []foundation.GridCoord{{X: -1}, {X: 1}, {X: -1}}
	region, err := interest.ChunkSet(8, coords...)
	if err != nil {
		t.Fatal(err)
	}
	coords[0].X = 0
	if boxes := region.CandidateBounds(2); len(boxes) != 2 ||
		boxes[0].Min != position(-8, 0) || boxes[1].Min != position(8, 0) ||
		len(region.CandidateBounds(1)) != 0 {
		t.Fatalf("candidate bounds: %+v", boxes)
	}
	region.CandidateBounds(2)[0] = foundation.Bounds{}
	west := spawn(t, space, entity.Spec{Kind: "city", Position: position(-8, 0)})
	middle := spawn(t, space, entity.Spec{Kind: "city", Position: position(0, 0)})
	east := spawn(t, space, entity.Spec{Kind: "city", Position: position(8, 0)})
	spawn(t, space, entity.Spec{Kind: "city", Position: position(8, 8)})
	checkQuery := func() {
		t.Helper()
		views, err := space.Query(region)
		if err != nil || len(views) != 2 || views[0].ID != west || views[1].ID != east {
			t.Fatalf("chunk query: %+v, %v", views, err)
		}
	}
	checkQuery()
	observer := space.NewObserver()
	allow := func(v entity.View) bool { return v.ID != east }
	frame, err := observer.Pull(region, allow)
	if err != nil || len(frame.Changes) != 1 ||
		frame.Changes[0].ID != west || frame.Changes[0].Kind != interest.Enter {
		t.Fatalf("initial authorized frame: %+v, %v", frame, err)
	}

	westBounds, eastBounds := bounds, bounds
	westBounds.Max.X, eastBounds.Min.X = 0, 0
	applyPlan(t, space, "split-between-chunks", 1, []partition.Cell{
		{ID: "cell", Bounds: westBounds}, {ID: "east", Bounds: eastBounds},
	})
	checkQuery()
	for _, id := range []foundation.EntityID{middle, east} {
		if _, ok := space.Ghost("cell", id); !ok {
			t.Fatalf("missing ghost for entity %d", id)
		}
	}
	local, err := space.QueryCell("cell", region)
	if err != nil || len(local) != 2 || local[0].ID != west || local[1].ID != east {
		t.Fatalf("selected local Real and selected Ghost: %+v, %v", local, err)
	}
	frame, err = observer.Pull(region, allow)
	if err != nil || len(frame.Changes) != 0 {
		t.Fatalf("geometry-only update emitted a visibility change: %+v, %v", frame, err)
	}

	if err := space.Apply(context.Background(), entity.Command{
		Target: middle, Kind: entity.Move, Vector: position(8, 1),
	}); err != nil {
		t.Fatal(err)
	}
	frame, err = observer.Pull(region, allow)
	if err != nil || len(frame.Changes) != 1 ||
		frame.Changes[0].ID != middle || frame.Changes[0].Kind != interest.Enter {
		t.Fatalf("motion into selected chunk: %+v, %v", frame, err)
	}

	if _, err := interest.ChunkSet(8); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("empty chunk set: %v", err)
	}
	if _, err := interest.ChunkSet(8, foundation.GridCoord{X: 1<<52 + 1}); !errors.Is(err, interest.ErrRegion) {
		t.Fatalf("invalid chunk set: %v", err)
	}
}

func TestTopologyQueriesUseCommittedSharedEdges(t *testing.T) {
	space := setup(t)
	box := func(x0, y0, x1, y1 float64) foundation.Bounds {
		return foundation.Bounds{Min: foundation.Vec2{X: x0, Y: y0}, Max: foundation.Vec2{X: x1, Y: y1}}
	}
	check := func(got, want []foundation.CellID, err error) {
		t.Helper()
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("query: got %v, want %v, err %v", got, want, err)
		}
	}
	neighbors, err := space.QueryNeighbors(nil, "cell")
	check(neighbors, nil, err)
	applyPlan(t, space, "t-junction", 1, []partition.Cell{
		{ID: "cell", Bounds: box(-64, -64, 0, 64)},
		{ID: "sw", Bounds: box(0, -64, 32, 0)},
		{ID: "nw", Bounds: box(0, 0, 32, 64)},
		{ID: "se", Bounds: box(32, -64, 64, 0)},
		{ID: "ne", Bounds: box(32, 0, 64, 64)},
	})
	neighbors, err = space.QueryNeighbors([]foundation.CellID{"prefix"}, "cell")
	check(neighbors, []foundation.CellID{"prefix", "nw", "sw"}, err)
	neighbors, err = space.QueryNeighbors(nil, "nw")
	check(neighbors, []foundation.CellID{"cell", "ne", "sw"}, err)
	neighbors, err = space.QueryNeighbors([]foundation.CellID{"prefix"}, "missing")
	if !errors.Is(err, world.ErrCell) || len(neighbors) != 1 || neighbors[0] != "prefix" {
		t.Fatalf("unknown cell: %v, %v", neighbors, err)
	}
	check(space.QueryIntersectingCells(nil, box(0, 0, 32, 0)), []foundation.CellID{"ne", "nw"}, nil)

	applyPlan(t, space, "merge", 2, []partition.Cell{{ID: "cell", Bounds: bounds}})
	check(space.QueryIntersectingCells(nil, box(0, 0, 32, 0)), []foundation.CellID{"cell"}, nil)
	neighbors, err = space.QueryNeighbors(nil, "cell")
	check(neighbors, nil, err)
}

func BenchmarkDisconnectedChunkSet(b *testing.B) {
	ctx := context.Background()
	space := setup(b)
	for y := -64; y < 64; y++ {
		for x := -64; x < 64; x++ {
			if _, err := space.Spawn(ctx, entity.Spec{
				Kind: "city", Position: foundation.Vec2{X: float64(x), Y: float64(y)},
			}); err != nil {
				b.Fatal(err)
			}
		}
	}
	region, err := interest.ChunkSet(8, foundation.GridCoord{X: -8, Y: -8}, foundation.GridCoord{X: 7, Y: 7})
	if err != nil {
		b.Fatal(err)
	}
	envelope, err := interest.Rectangle(region.Bounds())
	if err != nil {
		b.Fatal(err)
	}
	coarse := func(regionToQuery interest.Region) ([]entity.View, error) {
		views, err := space.Query(regionToQuery)
		return slices.DeleteFunc(views, func(v entity.View) bool { return !region.Contains(v.Position) }), err
	}
	exactViews, err := space.Query(region)
	if err != nil {
		b.Fatal(err)
	}
	coarseViews, err := coarse(envelope)
	if err != nil || len(exactViews) != 2*8*8 || !slices.EqualFunc(exactViews, coarseViews, func(a, b entity.View) bool {
		return a.ID == b.ID && a.Position == b.Position
	}) {
		b.Fatalf("queries differ: exact=%d coarse=%d err=%v", len(exactViews), len(coarseViews), err)
	}

	for _, workload := range []struct {
		name   string
		region interest.Region
		query  func(interest.Region) ([]entity.View, error)
	}{
		{"candidate_boxes", region, space.Query},
		{"envelope_then_filter", envelope, coarse},
	} {
		b.Run(workload.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := workload.query(workload.region); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
