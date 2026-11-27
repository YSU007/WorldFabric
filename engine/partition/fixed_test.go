package partition_test

import (
	"errors"
	"math"
	"slices"
	"strconv"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

func box(minX, minY, maxX, maxY float64) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: minX, Y: minY},
		Max: foundation.Vec2{X: maxX, Y: maxY},
	}
}

func TestFixedBoundaries(t *testing.T) {
	tiles := []partition.Cell{
		{ID: "west", Bounds: box(-8, -8, 0, 8)},
		{ID: "upper", Bounds: box(0, 0, 8, 8)},
		{ID: "lower", Bounds: box(0, -8, 8, 0)},
	}
	layout, err := partition.NewFixed(box(-8, -8, 8, 8), tiles)
	if err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		point foundation.Vec2
		want  foundation.CellID
	}{
		{point: foundation.Vec2{X: -8, Y: -8}, want: "west"},
		{point: foundation.Vec2{X: math.Nextafter(0, -1)}, want: "west"},
		{point: foundation.Vec2{}, want: "upper"},
		{point: foundation.Vec2{X: 0, Y: -1}, want: "lower"},
		{point: foundation.Vec2{X: math.Nextafter(8, 0), Y: 1}, want: "upper"},
		{point: foundation.Vec2{X: 8, Y: 1}},
		{point: foundation.Vec2{X: -9, Y: 1}},
		{point: foundation.Vec2{X: math.NaN(), Y: 1}},
	} {
		got, ok := layout.Locate(tt.point)
		if got != tt.want || ok != (tt.want != "") {
			t.Errorf("Locate(%v) = (%q,%v), want %q", tt.point, got, ok, tt.want)
		}
	}

	for _, tt := range []struct {
		bounds foundation.Bounds
		want   []foundation.CellID
	}{
		{bounds: box(-10, -10, -8, -8), want: []foundation.CellID{"west"}},
		{bounds: box(-10, -8, 0, 0), want: []foundation.CellID{"lower", "upper", "west"}},
		{bounds: box(0, -10, 8, 0), want: []foundation.CellID{"lower", "upper"}},
		{bounds: box(0, 0, 0, 0), want: []foundation.CellID{"upper"}},
		{bounds: box(8, 8, 10, 10)},
		{bounds: box(1, 0, 0, 0)},
		{bounds: box(0, 0, math.Inf(1), 1)},
	} {
		want := append([]foundation.CellID{"prefix"}, tt.want...)
		got := layout.Intersect([]foundation.CellID{"prefix"}, tt.bounds)
		if !slices.Equal(got, want) {
			t.Errorf("Intersect(%v) = %v, want %v", tt.bounds, got, want)
		}
	}

	tiles[1] = partition.Cell{}
	copyOfCells := layout.Cells()
	copyOfCells[1] = partition.Cell{}
	wantBounds := box(0, 0, 8, 8)
	if gotBounds, ok := layout.BoundsOf("upper"); !ok || gotBounds != wantBounds {
		t.Fatalf("BoundsOf(upper) = (%v,%v), want %v", gotBounds, ok, wantBounds)
	}
	if got := layout.Cells()[1]; got != (partition.Cell{ID: "upper", Bounds: wantBounds}) {
		t.Fatalf("layout was modified through caller storage: %v", got)
	}
}

func TestFixedRejectsInvalidLayouts(t *testing.T) {
	world := box(0, 0, 4, 4)
	west := partition.Cell{ID: "west", Bounds: box(0, 0, 2, 4)}
	for _, tt := range []struct {
		name  string
		world foundation.Bounds
		cells []partition.Cell
	}{
		{name: "empty", world: world},
		{name: "invalid world", world: box(0, 0, 0, 4), cells: []partition.Cell{west}},
		{name: "nonfinite world", world: box(0, 0, 4, math.Inf(1)), cells: []partition.Cell{west}},
		{name: "edge gap", world: world, cells: []partition.Cell{west}},
		{name: "central slit", world: world, cells: []partition.Cell{west, {ID: "east", Bounds: box(math.Nextafter(2, 4), 0, 4, 4)}}},
		{name: "interior hole", world: world, cells: []partition.Cell{west, {ID: "east", Bounds: box(2, 1, 4, 4)}}},
		{name: "overlap", world: world, cells: []partition.Cell{west, {ID: "east", Bounds: box(1, 0, 4, 4)}}},
		{name: "equal area gap and overlap", world: world, cells: []partition.Cell{west, {ID: "east", Bounds: box(1, 0, 3, 4)}}},
		{name: "identical rectangles", world: world, cells: []partition.Cell{{ID: "a", Bounds: world}, {ID: "b", Bounds: world}}},
		{name: "outside", world: world, cells: []partition.Cell{west, {ID: "east", Bounds: box(2, 0, 5, 4)}}},
		{name: "empty extent", world: world, cells: []partition.Cell{{ID: "a", Bounds: world}, {ID: "b", Bounds: box(2, 2, 2, 4)}}},
		{name: "duplicate ID", world: world, cells: []partition.Cell{west, {ID: "west", Bounds: box(2, 0, 4, 4)}}},
		{name: "empty ID", world: world, cells: []partition.Cell{{Bounds: world}}},
		{name: "nonfinite cell", world: world, cells: []partition.Cell{{ID: "a", Bounds: box(math.NaN(), 0, 4, 4)}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := partition.NewFixed(tt.world, tt.cells)
			if got != nil || !errors.Is(err, partition.ErrInvalidLayout) {
				t.Fatalf("NewFixed() = (%v,%v), want ErrInvalidLayout", got, err)
			}
		})
	}
}

func TestFixedExtremeFiniteBounds(t *testing.T) {
	const maxFloat = math.MaxFloat64
	world := box(-maxFloat, -maxFloat, maxFloat, maxFloat)
	tiles := []partition.Cell{
		{ID: "left", Bounds: box(-maxFloat, -maxFloat, 0, maxFloat)},
		{ID: "right", Bounds: box(0, -maxFloat, maxFloat, maxFloat)},
	}
	layout, err := partition.NewFixed(world, tiles)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := layout.Locate(foundation.Vec2{X: -maxFloat, Y: -maxFloat}); !ok || got != "left" {
		t.Fatalf("Locate extreme minimum = (%q,%v)", got, ok)
	}
	if got := layout.Intersect(nil, world); !slices.Equal(got, []foundation.CellID{"left", "right"}) {
		t.Fatalf("Intersect extreme world = %v", got)
	}
}

func FuzzFixedCoverage(f *testing.F) {
	f.Add([]byte{0, 0, 8, 8}, byte(0), byte(0), byte(8), byte(8))
	f.Add([]byte{0, 0, 4, 8, 4, 0, 8, 4, 4, 4, 8, 8}, byte(4), byte(4), byte(4), byte(4))
	f.Add([]byte{0, 0, 5, 8, 4, 0, 7, 8}, byte(1), byte(2), byte(5), byte(6))
	f.Fuzz(func(t *testing.T, data []byte, x0byte, y0byte, x1byte, y1byte byte) {
		const side = 8
		data = data[:min(len(data), 128)]
		valid := true
		var count [side][side]int
		var owners [side][side]foundation.CellID
		tiles := make([]partition.Cell, 0, len(data)/4)
		for i := 0; i+3 < len(data); i += 4 {
			x0, y0, x1, y1 := int(data[i]%9), int(data[i+1]%9), int(data[i+2]%9), int(data[i+3]%9)
			id := foundation.CellID(strconv.Itoa(i / 4))
			tiles = append(tiles, partition.Cell{ID: id, Bounds: box(float64(x0), float64(y0), float64(x1), float64(y1))})
			valid = valid && x0 < x1 && y0 < y1
			for x := x0; x < x1; x++ {
				for y := y0; y < y1; y++ {
					count[x][y]++
					owners[x][y] = id
				}
			}
		}
		for x := range side {
			for y := range side {
				valid = valid && count[x][y] == 1
			}
		}
		layout, err := partition.NewFixed(box(0, 0, side, side), tiles)
		if valid != (err == nil) {
			t.Fatalf("validation = %v, reference valid = %v, tiles = %v", err, valid, tiles)
		}
		if !valid {
			return
		}
		for x := range side {
			for y := range side {
				p := foundation.Vec2{X: float64(x), Y: float64(y)}
				got, ok := layout.Locate(p)
				if !ok || got != owners[x][y] {
					t.Fatalf("Locate(%v) = (%q,%v), want %q", p, got, ok, owners[x][y])
				}
			}
		}
		x0, x1 := int(x0byte%9), int(x1byte%9)
		y0, y1 := int(y0byte%9), int(y1byte%9)
		x0, x1 = min(x0, x1), max(x0, x1)
		y0, y1 = min(y0, y1), max(y0, y1)
		seen := make(map[foundation.CellID]struct{})
		for x := x0; x <= min(x1, side-1); x++ {
			for y := y0; y <= min(y1, side-1); y++ {
				seen[owners[x][y]] = struct{}{}
			}
		}
		want := make([]foundation.CellID, 0, len(seen))
		for id := range seen {
			want = append(want, id)
		}
		slices.Sort(want)
		query := box(float64(x0), float64(y0), float64(x1), float64(y1))
		if got := layout.Intersect(nil, query); !slices.Equal(got, want) {
			t.Fatalf("Intersect(%v) = %v, want %v", query, got, want)
		}
	})
}
