package interest

import (
	"errors"
	"math"
	"slices"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestPolygonConcaveBoundaryAndCopiedRing(t *testing.T) {
	vertices := []foundation.Vec2{
		{X: -2, Y: -2}, {X: 2, Y: -2}, {X: 2, Y: 2},
		{Y: 2}, {}, {X: -2}, {X: -2, Y: -2},
	}
	original := slices.Clone(vertices)
	region, err := Polygon(vertices)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(original)
	reversed, err := Polygon(original)
	if err != nil {
		t.Fatal(err)
	}
	clear(vertices)
	for _, test := range []struct {
		point foundation.Vec2
		in    bool
	}{
		{foundation.Vec2{X: -1, Y: 1}, false},
		{foundation.Vec2{X: -1, Y: -1}, true},
		{foundation.Vec2{X: 1, Y: 1}, true},
		{foundation.Vec2{X: -2}, true},
		{foundation.Vec2{}, true},
		{foundation.Vec2{Y: 1}, true},
		{foundation.Vec2{X: 2, Y: 1}, true},
		{foundation.Vec2{X: 3, Y: -2}, false},
		{foundation.Vec2{X: -1, Y: math.SmallestNonzeroFloat64}, false},
	} {
		if region.Contains(test.point) != test.in || reversed.Contains(test.point) != test.in {
			t.Errorf("contains %+v should be %t", test.point, test.in)
		}
	}
}

func TestPolygonHandlesExtremeFiniteCoordinates(t *testing.T) {
	for _, scale := range []float64{2 * math.SmallestNonzeroFloat64, 1, 1e308} {
		region, err := Polygon([]foundation.Vec2{{X: -scale, Y: -scale}, {X: scale, Y: -scale}, {X: scale, Y: scale}})
		if err != nil {
			t.Fatal(err)
		}
		if !region.Contains(foundation.Vec2{}) ||
			!region.Contains(foundation.Vec2{X: scale / 2}) ||
			region.Contains(foundation.Vec2{Y: scale / 2}) ||
			region.Contains(foundation.Vec2{Y: math.SmallestNonzeroFloat64}) {
			t.Fatalf("triangle inclines incorrectly at scale %g", scale)
		}
	}
}

func TestPolygonRejectsInvalidRing(t *testing.T) {
	for _, vertices := range [][]foundation.Vec2{
		nil, {{}, {X: 1}, {X: 2}}, {{}, {X: 1}, {Y: 1}, {X: 1}},
		{{}, {X: 1}, {Y: math.Inf(1)}},
	} {
		if _, err := Polygon(vertices); !errors.Is(err, ErrRegion) {
			t.Fatalf("invalid vertices accepted: %v (%v)", vertices, err)
		}
	}
}
