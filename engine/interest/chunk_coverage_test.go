package interest

import (
	"encoding/base64"
	"math"
	"math/rand"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestChunkCoveragePackedRowsMatchCoordinateReference(t *testing.T) {
	random := rand.New(rand.NewSource(43))
	for _, width := range []int64{1, 3, 7, 8, 9, 255, 256} {
		lo := foundation.GridCoord{X: -15, Y: -3}
		hi := foundation.GridCoord{X: lo.X + width - 1, Y: lo.Y + 4}
		coverage, err := NewChunkCoverage(lo, hi, 16)
		if err != nil {
			t.Fatal(err)
		}
		marked := make(map[foundation.GridCoord]bool)
		for range 6 {
			x1, x2 := lo.X+random.Int63n(width), lo.X+random.Int63n(width)
			y1, y2 := lo.Y+random.Int63n(5), lo.Y+random.Int63n(5)
			low := foundation.GridCoord{X: min(x1, x2), Y: min(y1, y2)}
			high := foundation.GridCoord{X: max(x1, x2), Y: max(y1, y2)}
			if err := coverage.Set(low, high); err != nil {
				t.Fatal(err)
			}
			for x := low.X; x <= high.X; x++ {
				for y := low.Y; y <= high.Y; y++ {
					marked[foundation.GridCoord{X: x, Y: y}] = true
				}
			}
		}
		for x := lo.X - 1; x <= hi.X+1; x++ {
			for y := lo.Y - 1; y <= hi.Y+1; y++ {
				coord := foundation.GridCoord{X: x, Y: y}
				point := foundation.Vec2{X: float64(x) * 16, Y: float64(y) * 16}
				if got := coverage.Contains(point); got != marked[coord] {
					t.Fatalf("width=%d coord=%+v covered=%t, want %t", width, coord, got, marked[coord])
				}
			}
		}
		if !coverage.Valid() {
			t.Fatalf("marked coverage with width %d has an invalid wire encoding", width)
		}
	}
}

func TestChunkCoverageExactEdgesAndWireBudget(t *testing.T) {
	coverage, err := NewChunkCoverage(foundation.GridCoord{X: -128, Y: -128}, foundation.GridCoord{X: 127, Y: 127}, 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(coverage.Bits) != 8192 || base64.StdEncoding.EncodedLen(len(coverage.Bits)) != 10_924 {
		t.Fatalf("4096 map mask length = %d / %d encoded", len(coverage.Bits), base64.StdEncoding.EncodedLen(len(coverage.Bits)))
	}
	selected := foundation.GridCoord{X: -1}
	if err := coverage.Set(selected, selected); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		point float64
		want  bool
	}{
		{-16, true},
		{math.Nextafter(-16, math.Inf(-1)), false},
		{math.Nextafter(0, math.Inf(-1)), true},
		{0, false},
	} {
		if got := coverage.Contains(foundation.Vec2{X: tc.point}); got != tc.want {
			t.Fatalf("x=%g covered=%t, want %t", tc.point, got, tc.want)
		}
	}
	for _, invalid := range []ChunkCoverage{
		{Origin: foundation.GridCoord{X: 1 << 52}, Size: 1, Width: 2, Height: 1, Bits: []byte{0}},
		{Origin: foundation.GridCoord{Y: math.MaxInt64}, Size: 1, Width: 1, Height: 2, Bits: []byte{0}},
		{Size: 1, Width: math.MaxUint32, Height: math.MaxUint32, Bits: []byte{0}},
		{Size: 1, Width: 9, Height: 1, Bits: []byte{0}},
		{Size: 1, Width: 1, Height: 1, Bits: []byte{0x80}},
		{Size: math.Inf(1), Width: 1, Height: 1, Bits: []byte{0}},
	} {
		if invalid.Valid() {
			t.Fatalf("accepted unsafe coverage %+v", invalid)
		}
	}
	if _, err := NewChunkCoverage(foundation.GridCoord{}, foundation.GridCoord{X: 512, Y: 512}, 16); err == nil {
		t.Fatal("over-budget coverage was allocated")
	}
}
