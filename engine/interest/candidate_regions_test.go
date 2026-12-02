package interest

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestRectanglesClosedUnionAndIndependentCandidateBounds(t *testing.T) {
	left := coverageBox(-4, -1, 1, 1)
	shared := coverageBox(1, -1, 2, 1)
	right := coverageBox(4, -1, 5, 1)
	point := coverageBox(0, 4, 0, 4)
	input := []foundation.Bounds{right, shared, left, point, left}
	region, err := Rectangles(input...)
	if err != nil {
		t.Fatal(err)
	}
	clear(input)

	if region.Bounds() != coverageBox(-4, -1, 5, 4) || region.CellBounds() != nil ||
		region.ChunkCoverage() != nil || region.CandidateBounds(3) != nil {
		t.Fatalf("incorrect rectangle bounds or candidate budget: %+v", region)
	}
	want := []foundation.Bounds{left, point, shared, right}
	boxes := region.CandidateBounds(len(want))
	if !reflect.DeepEqual(boxes, want) {
		t.Fatalf("candidate ordering or deduplication = %+v, want %+v", boxes, want)
	}
	clear(boxes)
	var visited []foundation.Bounds
	if !region.VisitCandidateBounds(func(box foundation.Bounds) { visited = append(visited, box) }) ||
		!reflect.DeepEqual(visited, want) {
		t.Fatalf("rectangle visits = %+v, want %+v", visited, want)
	}

	for _, test := range []struct {
		pos  foundation.Vec2
		want bool
	}{
		{foundation.Vec2{X: -4, Y: -1}, true},
		{foundation.Vec2{X: 1, Y: 1}, true},
		{foundation.Vec2{X: 2, Y: 1}, true},
		{foundation.Vec2{X: math.Nextafter(2, math.Inf(1)), Y: 1}, false},
		{foundation.Vec2{X: 3}, false},
		{foundation.Vec2{X: 5, Y: 1}, true},
		{foundation.Vec2{Y: 4}, true},
		{foundation.Vec2{Y: 3}, false},
	} {
		if got := region.Contains(test.pos); got != test.want {
			t.Errorf("union contains %v = %t, want %t", test.pos, got, test.want)
		}
	}
}

func TestCandidateRegionInvalidInputs(t *testing.T) {
	valid := coverageBox(0, 0, 1, 1)
	if _, err := Rectangles(); !errors.Is(err, ErrRegion) {
		t.Fatalf("empty rectangles returned %v", err)
	}
	cell := foundation.GridCoord{}
	mask := coverageWithChunks(t, cell, cell, 1, []foundation.GridCoord{cell})
	for _, box := range []foundation.Bounds{
		coverageBox(1, 0, 0, 1),
		coverageBox(0, 0, math.NaN(), 1),
		coverageBox(0, 0, 1, math.Inf(1)),
	} {
		if _, err := Rectangles(valid, box); !errors.Is(err, ErrRegion) {
			t.Errorf("invalid rectangle %+v returned %v", box, err)
		}
		if _, err := ChunkMask(box, mask); !errors.Is(err, ErrRegion) {
			t.Errorf("invalid clipping bounds %+v returned %v", box, err)
		}
	}
	for _, invalid := range []*ChunkCoverage{nil, {}, {Size: 1, Width: 1, Height: 1, Bits: []byte{0x80}}} {
		if _, err := ChunkMask(valid, invalid); !errors.Is(err, ErrRegion) {
			t.Errorf("invalid coverage %+v returned %v", invalid, err)
		}
	}
	empty, err := ChunkMask(valid, coverageWithChunks(t, cell, cell, 1, nil))
	if err != nil || !empty.Valid() || empty.Contains(foundation.Vec2{}) {
		t.Fatalf("empty valid mask = %+v, %v", empty, err)
	}
}

func TestSingleRectangleUnionUsesOriginalRegion(t *testing.T) {
	box := coverageBox(-2, -1, 5, 5)
	want, err := Rectangle(box)
	if err != nil {
		t.Fatal(err)
	}
	for _, input := range [][]foundation.Bounds{{box}, {box, box, box}} {
		got, err := Rectangles(input...)
		if err != nil || got != want {
			t.Fatalf("single rectangle union = %+v, %v, want %+v", got, err, want)
		}
	}
}

func TestChunkMaskClipsExactMembershipAndCopiesCoverage(t *testing.T) {
	lo, hi := foundation.GridCoord{X: -2}, foundation.GridCoord{X: 2}
	mask := coverageWithChunks(t, lo, hi, 2, []foundation.GridCoord{lo, {}, hi})
	clipping := coverageBox(-3, 0.5, 4.25, 1.5)
	region, err := ChunkMask(clipping, mask)
	if err != nil {
		t.Fatal(err)
	}
	copy := region.ChunkCoverage()
	if !reflect.DeepEqual(copy, mask) || region.Bounds() != clipping ||
		region.CandidateBounds(8) != nil || region.CellBounds() != nil ||
		region.VisitCandidateBounds(func(foundation.Bounds) { t.Error("ChunkMask exposed individual boxes") }) {
		t.Fatal("chunk mask did not preserve its clipping box and independent coverage")
	}

	clear(mask.Bits)
	mask.Size = 0
	clear(copy.Bits)
	copy.Origin = foundation.GridCoord{}
	if next := region.ChunkCoverage(); !next.Valid() || next.Origin != lo || !next.Contains(foundation.Vec2{X: 4, Y: 1}) {
		t.Fatalf("copy mutation changed stored coverage: %+v", next)
	}
	for _, test := range []struct {
		x, y float64
		want bool
	}{
		{-3, 0.5, true},
		{math.Nextafter(-3, math.Inf(-1)), 1, false},
		{math.Nextafter(-2, math.Inf(-1)), 1, true},
		{-2, 1, false},
		{0, 1, true},
		{2, 1, false},
		{3, 1, false},
		{4.25, 1.5, true},
		{math.Nextafter(4.25, math.Inf(1)), 1, false},
		{4, math.Nextafter(1.5, math.Inf(1)), false},
	} {
		if got := region.Contains(foundation.Vec2{X: test.x, Y: test.y}); got != test.want {
			t.Errorf("mask contains (%g,%g) = %t, want %t", test.x, test.y, got, test.want)
		}
	}
}
