package foundation

import (
	"math"
	"testing"
)

func TestLocateGrid(t *testing.T) {
	for _, tc := range []struct {
		value, size float64
		want        int64
	}{
		{-10, 10, -1}, {-10.1, 10, -2}, {-0.01, 10, -1},
		{0, 10, 0}, {10, 10, 1}, {math.Nextafter(10, 0), 10, 0},
		{-math.SmallestNonzeroFloat64, 10, -1},
	} {
		got, err := LocateGrid(Vec2{X: tc.value, Y: tc.value}, tc.size)
		if err != nil || got != (GridCoord{X: tc.want, Y: tc.want}) {
			t.Fatalf("LocateGrid(%g, %g) = %v, %v", tc.value, tc.size, got, err)
		}
	}
	for _, tc := range []struct {
		value, size float64
	}{{math.NaN(), 1}, {0, 0}, {0, math.Inf(1)}, {math.MaxFloat64, 1}} {
		if _, err := LocateGrid(Vec2{X: tc.value}, tc.size); err == nil {
			t.Fatalf("LocateGrid(%g, %g) accepted invalid input", tc.value, tc.size)
		}
	}
}

func TestBoundsOwnershipAndQuery(t *testing.T) {
	point := Vec2{X: 1, Y: 1}
	a := Bounds{Min: Vec2{}, Max: Vec2{X: 1, Y: 2}}
	b := Bounds{Min: Vec2{X: 1}, Max: Vec2{X: 2, Y: 2}}
	if a.Owns(point) || !b.Owns(point) || !a.Contains(point) {
		t.Fatal("half-open ownership and closed query disagree with contract")
	}
}
