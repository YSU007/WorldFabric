package interest

import (
	"math"
	"math/rand"
	"reflect"
	"sync"
	"testing"

	"distributed_world_engine/engine/foundation"
)

func TestChunkCoverageIntersectsPackedRowSpans(t *testing.T) {
	// Width 19 makes successive rows begin at different offsets within bytes.
	lo := foundation.GridCoord{X: -8, Y: -2}
	hi := foundation.GridCoord{X: 10, Y: 2}
	coverage := coverageWithChunks(t, lo, hi, 1, []foundation.GridCoord{
		{X: -8, Y: -2}, {X: 9, Y: -2},
		{X: -1, Y: -1}, {X: 9, Y: -1},
		{X: 10}, {X: -8, Y: 2},
	})
	for _, tc := range []struct {
		name                   string
		minX, minY, maxX, maxY float64
		want                   bool
	}{
		{"one byte includes first bit", -8, -2, -6.5, -1.5, true},
		{"one byte excludes earlier bit", -7, -2, -6.5, -1.5, false},
		{"multiple bytes include final bit", -4, -2, 9, -1.5, true},
		{"multiple bytes exclude bits on both ends", -7, -2, 8.5, -1.5, false},
		{"selected bit in an interior byte", -7, -1, 7.5, -0.5, true},
		{"partial rows include a central hit", -2.75, -2, -0.25, 0, true},
		{"masked columns exclude all row hits", -6.75, -2, -4.25, 2.5, false},
		{"empty row excludes shared bytes", -8, 1, 10.5, 1.5, false},
		{"clip through the left map edge", -12, -2.75, -8, -2, true},
		{"entirely outside allocation", 11, -3, 12, 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			box := coverageBox(tc.minX, tc.minY, tc.maxX, tc.maxY)
			if got := coverage.Intersects(box); got != tc.want {
				t.Fatalf("Intersects(%+v) = %t, want %t", box, got, tc.want)
			}
		})
	}
	empty := coverageWithChunks(t, lo, hi, 1, nil)
	if empty.Intersects(coverageBox(-12, -4, 15, 4)) {
		t.Fatal("an entirely empty mask intersects the enclosing rectangle")
	}
}

func TestChunkCoverageIntersectsHalfOpenOwnership(t *testing.T) {
	cell := foundation.GridCoord{X: -1, Y: 2}
	coverage := coverageWithChunks(t, cell, cell, 1, []foundation.GridCoord{cell})
	beforeZero := math.Nextafter(0, math.Inf(-1))
	beforeTop := math.Nextafter(3, math.Inf(-1))
	for _, tc := range []struct {
		box  foundation.Bounds
		want bool
	}{
		{coverageBox(-1, 2, -1, 2), true},
		{coverageBox(-2, 2, -1, 2), true},
		{coverageBox(-2, 2, math.Nextafter(-1, math.Inf(-1)), 2), false},
		{coverageBox(beforeZero, beforeTop, beforeZero, beforeTop), true},
		{coverageBox(0, 2, 0, beforeTop), false},
		{coverageBox(-1, 3, beforeZero, 3), false},
		{coverageBox(beforeZero, 2, 0, 2), true},
	} {
		if got := coverage.Intersects(tc.box); got != tc.want {
			t.Errorf("Intersects(%+v) = %t, want %t", tc.box, got, tc.want)
		}
	}
}

func TestChunkCoverageIntersectsCoordinateErrorFallback(t *testing.T) {
	cell := foundation.GridCoord{}
	coverage := coverageWithChunks(t, cell, cell, 1, nil)
	for _, box := range []foundation.Bounds{
		coverageBox(0, 0, math.MaxFloat64, 0),
		coverageBox(0, -math.MaxFloat64, 1, 0),
		coverageBox(math.MaxFloat64, 10, math.MaxFloat64, 20),
	} {
		if !coverage.Intersects(box) {
			t.Errorf("unsupported grid coordinate must preserve the candidate: %+v", box)
		}
	}
	for _, box := range []foundation.Bounds{
		coverageBox(2, 0, 1, 1),
		coverageBox(0, math.NaN(), 1, 1),
		coverageBox(0, 0, math.Inf(1), 1),
	} {
		if coverage.Intersects(box) {
			t.Errorf("invalid query bounds were accepted: %+v", box)
		}
	}
}

func TestChunkCoverageIntersectsMatchesChunkEnumeration(t *testing.T) {
	random := rand.New(rand.NewSource(118))
	sizes := []float64{0.1, 0.125, 1, 2.5}
	for mask := range 64 {
		width, height := 1+random.Int63n(21), 1+random.Int63n(5)
		lo := foundation.GridCoord{X: random.Int63n(13) - 6, Y: random.Int63n(13) - 6}
		hi := foundation.GridCoord{X: lo.X + width - 1, Y: lo.Y + height - 1}
		size := sizes[mask%len(sizes)]
		var selected []foundation.GridCoord
		var tiles []foundation.Bounds
		for y := lo.Y; y <= hi.Y; y++ {
			for x := lo.X; x <= hi.X; x++ {
				if random.Intn(5) != 0 {
					continue
				}
				cell := foundation.GridCoord{X: x, Y: y}
				tile, err := foundation.GridBounds(cell, size)
				if err != nil {
					t.Fatal(err)
				}
				selected = append(selected, cell)
				tiles = append(tiles, tile)
			}
		}
		coverage := coverageWithChunks(t, lo, hi, size, selected)
		sample := func(origin, span int64) float64 {
			edge := float64(origin+random.Int63n(span+4)-2) * size
			switch random.Intn(4) {
			case 0:
				return math.Nextafter(edge, math.Inf(-1))
			case 1:
				return math.Nextafter(edge, math.Inf(1))
			case 2:
				return edge + size/2
			default:
				return edge
			}
		}
		for query := range 32 {
			x1, x2 := sample(lo.X, width), sample(lo.X, width)
			y1, y2 := sample(lo.Y, height), sample(lo.Y, height)
			if query%4 == 0 {
				x2, y2 = x1, y1
			}
			box := coverageBox(min(x1, x2), min(y1, y2), max(x1, x2), max(y1, y2))
			// Scan the selected tiles as closed geometric intervals. This
			// reference does not inspect bytes or locate rectangle corners.
			want := false
			for _, tile := range tiles {
				if max(box.Min.X, tile.Min.X) <= min(box.Max.X, tile.Max.X) &&
					max(box.Min.Y, tile.Min.Y) <= min(box.Max.Y, tile.Max.Y) {
					want = true
					break
				}
			}
			if got := coverage.Intersects(box); got != want {
				t.Fatalf("mask=%d query=%d size=%g selected=%+v bounds=%+v: got %t, want %t", mask, query, size, selected, box, got, want)
			}
		}
	}
}

func TestRegionChunkCoverageOrderAndCopy(t *testing.T) {
	lo, hi := foundation.GridCoord{X: -5, Y: -1}, foundation.GridCoord{X: 5, Y: 1}
	middle := foundation.GridCoord{X: 4}
	want := coverageWithChunks(t, lo, hi, 2, []foundation.GridCoord{lo, middle, hi})
	first, err := ChunkSet(2, hi, lo, middle, hi, lo)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ChunkSet(2, middle, lo, hi)
	if err != nil {
		t.Fatal(err)
	}
	got := first.ChunkCoverage()
	if reversed := second.ChunkCoverage(); !reflect.DeepEqual(got, want) || !reflect.DeepEqual(reversed, want) {
		t.Fatalf("packing depends on order or duplicate coordinates: %+v, %+v, want %+v", got, reversed, want)
	}
	got.Bits[0] ^= 0xff
	got.Origin = foundation.GridCoord{}
	if next := first.ChunkCoverage(); !reflect.DeepEqual(next, want) {
		t.Fatalf("mutating a returned coverage affected the cached selection: %+v, want %+v", next, want)
	}
}

func TestRegionChunkCoverageUnavailable(t *testing.T) {
	for _, last := range []foundation.GridCoord{{X: MaxCoverageChunks}, {X: 511, Y: 512}} {
		region, err := ChunkSet(1, foundation.GridCoord{}, last)
		if err != nil {
			t.Fatal(err)
		}
		if !region.Contains(foundation.Vec2{X: float64(last.X), Y: float64(last.Y)}) || region.ChunkCoverage() != nil {
			t.Fatalf("wide ChunkSet lost exact membership or reported a packed mask: %+v", last)
		}
	}
	region, err := Rectangle(coverageBox(-1, -1, 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	if region.ChunkCoverage() != nil || (Region{}).ChunkCoverage() != nil {
		t.Fatal("a rectangle or zero Region reported a ChunkCoverage")
	}
}

func TestRegionChunkCoverageConcurrentFirstUse(t *testing.T) {
	lo, hi := foundation.GridCoord{X: -11, Y: -3}, foundation.GridCoord{X: 7, Y: 4}
	coords := []foundation.GridCoord{hi, {X: 1}, lo}
	region, err := ChunkSet(0.125, coords...)
	if err != nil {
		t.Fatal(err)
	}
	want := coverageWithChunks(t, lo, hi, 0.125, coords)
	const readers = 16
	var ready, done sync.WaitGroup
	ready.Add(readers)
	done.Add(readers)
	start := make(chan struct{})
	for reader := range readers {
		go func(copyOfRegion Region) {
			defer done.Done()
			ready.Done()
			<-start
			coverage := copyOfRegion.ChunkCoverage()
			if !reflect.DeepEqual(coverage, want) {
				t.Errorf("concurrent first packing = %+v, want %+v", coverage, want)
				return
			}
			coverage.Bits[0] ^= byte(reader + 1)
		}(region)
	}
	ready.Wait()
	close(start)
	done.Wait()
	if got := region.ChunkCoverage(); !reflect.DeepEqual(got, want) {
		t.Fatalf("concurrent writes to returned masks affected the cache: %+v, want %+v", got, want)
	}
}

func coverageBox(minX, minY, maxX, maxY float64) foundation.Bounds {
	return foundation.Bounds{Min: foundation.Vec2{X: minX, Y: minY}, Max: foundation.Vec2{X: maxX, Y: maxY}}
}

func coverageWithChunks(t *testing.T, lo, hi foundation.GridCoord, size float64, selected []foundation.GridCoord) *ChunkCoverage {
	t.Helper()
	mask, err := NewChunkCoverage(lo, hi, size)
	if err != nil {
		t.Fatal(err)
	}
	for _, cell := range selected {
		if err := mask.Set(cell, cell); err != nil {
			t.Fatal(err)
		}
	}
	if !mask.Valid() {
		t.Fatalf("invalid query fixture: %+v", mask)
	}
	return mask
}
