package interest

import (
	"errors"
	"math"
	"testing"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

func TestCellSetUsesHalfOpenOwnershipAtTJunction(t *testing.T) {
	point := func(x, y float64) foundation.Vec2 { return foundation.Vec2{X: x, Y: y} }
	box := func(x0, y0, x1, y1 float64) foundation.Bounds {
		return foundation.Bounds{Min: point(x0, y0), Max: point(x1, y1)}
	}
	layout, err := partition.NewFixed(box(-4, -2, 4, 2), []partition.Cell{
		{ID: "west", Bounds: box(-4, -2, 0, 2)},
		{ID: "lower", Bounds: box(0, -2, 4, 0)},
		{ID: "upper", Bounds: box(0, 0, 4, 2)},
	})
	if err != nil {
		t.Fatal(err)
	}
	ids := []foundation.CellID{"west", "upper", "west"}
	region, err := CellSet(layout, ids...)
	if err != nil || !region.Valid() {
		t.Fatalf("create cell set: %v", err)
	}
	ids[0] = "lower"
	first := region.CellBounds()
	if len(first) != 2 || first[0].Min != point(0, 0) || first[1].Min != point(-4, -2) {
		t.Fatalf("CellID ordering and deduplication: %v", first)
	}
	first[0] = foundation.Bounds{}
	for _, p := range []foundation.Vec2{
		point(-4, -2), point(math.Nextafter(0, -1), -1), point(0, -1), point(0, 0),
		point(2, math.Nextafter(0, -1)), point(2, 0), point(math.Nextafter(4, 0), 0),
		point(4, 1), point(-4, 2), point(8, 0),
	} {
		id, found := layout.Locate(p)
		want := found && (id == "west" || id == "upper")
		if region.Contains(p) != want {
			t.Errorf("cell set at %v: got %v want %v (layout cell %q)", p, region.Contains(p), want, id)
		}
	}
	for _, args := range [][]foundation.CellID{nil, {"unknown"}, {"west", "unknown"}} {
		if _, err := CellSet(layout, args...); !errors.Is(err, ErrRegion) {
			t.Errorf("invalid set %v: %v", args, err)
		}
	}
	if _, err := CellSet(nil, "west"); !errors.Is(err, ErrRegion) {
		t.Fatalf("nil layout: %v", err)
	}
}
