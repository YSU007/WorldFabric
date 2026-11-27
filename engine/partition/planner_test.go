package partition_test

import (
	"errors"
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

func makeFixed(t *testing.T, bounds foundation.Bounds, cells []partition.Cell) *partition.Fixed {
	t.Helper()
	fixed, err := partition.NewFixed(bounds, cells)
	if err != nil {
		t.Fatal(err)
	}
	return fixed
}

func requireOwner(t *testing.T, layout *partition.Fixed, x, y float64, want foundation.CellID) {
	t.Helper()
	got, ok := layout.Locate(foundation.Vec2{X: x, Y: y})
	if !ok || got != want {
		t.Fatalf("Locate(%g,%g) = (%q,%t), want %q", x, y, got, ok, want)
	}
}

func TestPlanSplitMoveMergeAndQuad(t *testing.T) {
	world := box(-8, -8, 8, 8)
	source := makeFixed(t, world, []partition.Cell{{ID: "root", Bounds: world}})
	split, err := partition.Split(source, "root", "east", partition.AxisX, 0)
	if err != nil {
		t.Fatal(err)
	}
	layout := makeFixed(t, world, split)
	requireOwner(t, source, 0, 0, "root")
	requireOwner(t, layout, -1, 0, "root")
	requireOwner(t, layout, 0, 0, "east")

	moved, err := partition.MoveBoundary(layout, "east", "root", partition.AxisX, 2)
	if err != nil {
		t.Fatal(err)
	}
	layout = makeFixed(t, world, moved)
	requireOwner(t, layout, 0, 0, "root")
	requireOwner(t, layout, 2, 0, "east")

	merged, err := partition.Merge(layout, "east", "root")
	if err != nil || !slices.Equal(merged, []partition.Cell{{ID: "east", Bounds: world}}) {
		t.Fatalf("merged = %+v, %v", merged, err)
	}
	quads, err := partition.QuadSplit(makeFixed(t, world, merged), "east", [3]foundation.CellID{"se", "nw", "ne"}, foundation.Vec2{})
	if err != nil {
		t.Fatal(err)
	}
	layout = makeFixed(t, world, quads)
	requireOwner(t, layout, -1, -1, "east")
	requireOwner(t, layout, 0, -1, "se")
	requireOwner(t, layout, -1, 0, "nw")
	requireOwner(t, layout, 0, 0, "ne")
}

func TestPlanRejectsBadGeometryAndIDs(t *testing.T) {
	world := box(0, 0, 4, 4)
	layout := makeFixed(t, world, []partition.Cell{
		{ID: "left", Bounds: box(0, 0, 2, 4)},
		{ID: "lower", Bounds: box(2, 0, 4, 2)},
		{ID: "upper", Bounds: box(2, 2, 4, 4)},
	})
	for _, tc := range []struct {
		name string
		run  func() ([]partition.Cell, error)
	}{
		{name: "nil layout", run: func() ([]partition.Cell, error) { return partition.Split(nil, "left", "new", partition.AxisX, 1) }},
		{name: "unknown Cell", run: func() ([]partition.Cell, error) { return partition.Split(layout, "absent", "new", partition.AxisX, 1) }},
		{name: "existing ID", run: func() ([]partition.Cell, error) { return partition.Split(layout, "left", "lower", partition.AxisX, 1) }},
		{name: "parent reused twice", run: func() ([]partition.Cell, error) { return partition.Split(layout, "left", "left", partition.AxisX, 1) }},
		{name: "empty new ID", run: func() ([]partition.Cell, error) { return partition.Split(layout, "left", "", partition.AxisX, 1) }},
		{name: "nonfinite", run: func() ([]partition.Cell, error) {
			return partition.Split(layout, "left", "new", partition.AxisX, math.NaN())
		}},
		{name: "edge", run: func() ([]partition.Cell, error) { return partition.Split(layout, "left", "new", partition.AxisX, 2) }},
		{name: "bad axis", run: func() ([]partition.Cell, error) { return partition.Split(layout, "left", "new", "z", 1) }},
		{name: "T-junction merge", run: func() ([]partition.Cell, error) { return partition.Merge(layout, "left", "lower") }},
		{name: "T-junction move", run: func() ([]partition.Cell, error) {
			return partition.MoveBoundary(layout, "left", "lower", partition.AxisX, 1)
		}},
		{name: "wrong shared axis", run: func() ([]partition.Cell, error) {
			return partition.MoveBoundary(layout, "lower", "upper", partition.AxisX, 3)
		}},
		{name: "duplicate quad ID", run: func() ([]partition.Cell, error) {
			return partition.QuadSplit(layout, "left", [3]foundation.CellID{"a", "a", "c"}, foundation.Vec2{X: 1, Y: 2})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cells, err := tc.run()
			if cells != nil || !errors.Is(err, partition.ErrInvalidPlan) {
				t.Fatalf("operation = (%+v,%v), want ErrInvalidPlan", cells, err)
			}
		})
	}
}

func TestChunkAlignedPlanKeepsStableKeys(t *testing.T) {
	world := box(-12, -3, 11, 6)
	const size = 5
	assignments := []partition.ChunkAssignment{
		{Cell: "west", Min: foundation.GridCoord{X: -3, Y: -1}, Max: foundation.GridCoord{X: 0, Y: 2}},
		{Cell: "east", Min: foundation.GridCoord{X: 0, Y: -1}, Max: foundation.GridCoord{X: 3, Y: 2}},
	}
	layout, err := partition.NewChunkAligned(world, assignments, size)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key  foundation.GridCoord
		want foundation.CellID
	}{
		{key: foundation.GridCoord{X: -3, Y: -1}, want: "west"},
		{key: foundation.GridCoord{X: -1, Y: 1}, want: "west"},
		{key: foundation.GridCoord{X: 0, Y: 0}, want: "east"},
		{key: foundation.GridCoord{X: 2, Y: 1}, want: "east"},
	} {
		got, err := partition.ChunkOwner(layout, tc.key, size)
		if err != nil || got != tc.want {
			t.Fatalf("ChunkOwner(%v) = (%q,%v), want %q", tc.key, got, err, tc.want)
		}
	}

	cut, err := partition.ChunkAlignedCut(world, partition.AxisX, -4, size)
	if err != nil || cut != -5 {
		t.Fatalf("aligned cut = %g, %v", cut, err)
	}
	moved, err := partition.MoveBoundary(layout, "west", "east", partition.AxisX, cut)
	if err != nil {
		t.Fatal(err)
	}
	key := foundation.GridCoord{X: -1, Y: 1}
	if got, err := partition.ChunkOwner(makeFixed(t, world, moved), key, size); got != "east" || err != nil {
		t.Fatalf("stable Chunk %v after reassignment = (%q,%v)", key, got, err)
	}
	nonaligned, err := partition.MoveBoundary(layout, "west", "east", partition.AxisX, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := partition.ChunkOwner(makeFixed(t, world, nonaligned), foundation.GridCoord{}, size); !errors.Is(err, partition.ErrInvalidPlan) {
		t.Fatalf("cross-boundary Chunk err = %v", err)
	}
	if _, err := partition.ChunkAlignedCut(box(1, 1, 4, 4), partition.AxisX, 3, size); !errors.Is(err, partition.ErrInvalidPlan) {
		t.Fatalf("short extent err = %v", err)
	}
}

func TestChunkAlignedCutAgreesWithCoordinateIndex(t *testing.T) {
	const cellSize = 0.1
	for _, target := range []float64{-0.5, -0.3, 0, 0.3, 0.5} {
		cut, err := partition.ChunkAlignedCut(box(-1, -1, 1, 1), partition.AxisX, target, cellSize)
		if err != nil {
			t.Fatal(err)
		}
		at, err := foundation.LocateGrid(foundation.Vec2{X: cut}, cellSize)
		before, beforeErr := foundation.LocateGrid(foundation.Vec2{X: math.Nextafter(cut, math.Inf(-1))}, cellSize)
		if err != nil || beforeErr != nil || before.X+1 != at.X {
			t.Fatalf("cut %g for %g indexes (%v,%v), errors (%v,%v)", cut, target, before, at, beforeErr, err)
		}
	}
}

func FuzzPartitionSplitMerge(f *testing.F) {
	f.Add(int16(21), int16(-4), uint8(1))
	f.Add(int16(12), int16(5), uint8(0))
	f.Fuzz(func(t *testing.T, rawRange, rawCut int16, rawAxis uint8) {
		extent := 2 + int(uint16(rawRange)%31)
		cut := 1 + int(uint16(rawCut)%uint16(extent-1))
		axis := partition.AxisX
		if rawAxis%2 != 0 {
			axis = partition.AxisY
		}
		world := box(0, 0, float64(extent), float64(extent))
		original := []partition.Cell{{ID: "p", Bounds: world}}
		initial := makeFixed(t, world, original)
		after, err := partition.Split(initial, "p", "q", axis, float64(cut))
		if err != nil {
			t.Fatal(err)
		}
		layout := makeFixed(t, world, after)
		for x := range extent {
			for y := range extent {
				at := x
				if axis == partition.AxisY {
					at = y
				}
				want := foundation.CellID("p")
				if at >= cut {
					want = "q"
				}
				requireOwner(t, layout, float64(x), float64(y), want)
			}
		}
		merged, err := partition.Merge(layout, "p", "q")
		if err != nil || !slices.Equal(merged, original) {
			t.Fatalf("split and merge = %+v, %v", merged, err)
		}
	})
}
