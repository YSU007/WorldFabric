package partition

import (
	"errors"
	"fmt"
	"math"

	"distributed_world_engine/engine/foundation"
)

type Axis string

const (
	AxisX Axis = "x"
	AxisY Axis = "y"
)

var ErrInvalidPlan = errors.New("invalid partition operation")

// Split applies one BSP cut. The lower side retains cell and the upper side
// receives newID. The original layout remains immutable.
func Split(layout *Fixed, cell, newID foundation.CellID, axis Axis, at float64) ([]Cell, error) {
	bounds, err := knownBounds(layout, cell)
	if err != nil {
		return nil, err
	}
	lower, upper, err := divide(bounds, axis, at)
	if err != nil {
		return nil, err
	}
	return replace(layout, []foundation.CellID{cell}, []Cell{
		{ID: cell, Bounds: lower},
		{ID: newID, Bounds: upper},
	})
}

// Merge combines two rectangles sharing a complete edge. The retained ID can
// belong to either side of that edge.
func Merge(layout *Fixed, keep, remove foundation.CellID) ([]Cell, error) {
	a, b, err := adjacent(layout, keep, remove)
	if err != nil {
		return nil, err
	}
	return replace(layout, []foundation.CellID{keep, remove}, []Cell{{ID: keep, Bounds: union(a, b)}})
}

// MoveBoundary shifts a shared, complete edge without changing either CellID.
func MoveBoundary(layout *Fixed, a, b foundation.CellID, axis Axis, at float64) ([]Cell, error) {
	first, second, err := adjacent(layout, a, b)
	if err != nil {
		return nil, err
	}
	edge, _ := sharedAxis(first, second)
	if edge != axis {
		return nil, fmt.Errorf("%w: axis does not cross the shared edge", ErrInvalidPlan)
	}
	lower, upper, err := divide(union(first, second), axis, at)
	if err != nil {
		return nil, err
	}
	if axisMin(first, axis) > axisMin(second, axis) {
		lower, upper = upper, lower
	}
	return replace(layout, []foundation.CellID{a, b}, []Cell{{ID: a, Bounds: lower}, {ID: b, Bounds: upper}})
}

// QuadSplit retains the parent ID in the lower-X/lower-Y quadrant. newIDs
// identify the higher-X/lower-Y, lower-X/higher-Y and higher-X/higher-Y quadrants.
func QuadSplit(layout *Fixed, cell foundation.CellID, newIDs [3]foundation.CellID, cut foundation.Vec2) ([]Cell, error) {
	bounds, err := knownBounds(layout, cell)
	if err != nil {
		return nil, err
	}
	west, east, err := divide(bounds, AxisX, cut.X)
	if err != nil {
		return nil, err
	}
	sw, nw, err := divide(west, AxisY, cut.Y)
	if err != nil {
		return nil, err
	}
	se, ne, err := divide(east, AxisY, cut.Y)
	if err != nil {
		return nil, err
	}
	return replace(layout, []foundation.CellID{cell}, []Cell{
		{ID: cell, Bounds: sw},
		{ID: newIDs[0], Bounds: se},
		{ID: newIDs[1], Bounds: nw},
		{ID: newIDs[2], Bounds: ne},
	})
}

// Mergeable reports whether two rectangles share a complete edge.
func Mergeable(a, b foundation.Bounds) bool {
	_, ok := sharedAxis(a, b)
	return positive(a) && positive(b) && ok
}

func sharedAxis(a, b foundation.Bounds) (Axis, bool) {
	switch {
	case a.Min.Y == b.Min.Y && a.Max.Y == b.Max.Y && (a.Max.X == b.Min.X || b.Max.X == a.Min.X):
		return AxisX, true
	case a.Min.X == b.Min.X && a.Max.X == b.Max.X && (a.Max.Y == b.Min.Y || b.Max.Y == a.Min.Y):
		return AxisY, true
	default:
		return "", false
	}
}

func adjacent(layout *Fixed, a, b foundation.CellID) (foundation.Bounds, foundation.Bounds, error) {
	first, err := knownBounds(layout, a)
	if err != nil {
		return foundation.Bounds{}, foundation.Bounds{}, err
	}
	second, err := knownBounds(layout, b)
	if err != nil {
		return foundation.Bounds{}, foundation.Bounds{}, err
	}
	if _, ok := sharedAxis(first, second); !ok {
		return foundation.Bounds{}, foundation.Bounds{}, fmt.Errorf("%w: cells must share a complete edge", ErrInvalidPlan)
	}
	return first, second, nil
}

func knownBounds(layout *Fixed, cell foundation.CellID) (foundation.Bounds, error) {
	if layout != nil {
		if b, ok := layout.BoundsOf(cell); ok {
			return b, nil
		}
	}
	return foundation.Bounds{}, fmt.Errorf("%w: unknown cell %q", ErrInvalidPlan, cell)
}

func divide(bounds foundation.Bounds, axis Axis, at float64) (foundation.Bounds, foundation.Bounds, error) {
	if (axis != AxisX && axis != AxisY) || !(axisMin(bounds, axis) < at && at < axisMax(bounds, axis)) {
		return foundation.Bounds{}, foundation.Bounds{}, fmt.Errorf("%w: cut must be inside the cell on a valid axis", ErrInvalidPlan)
	}
	a, b := bounds, bounds
	if axis == AxisX {
		a.Max.X, b.Min.X = at, at
	} else {
		a.Max.Y, b.Min.Y = at, at
	}
	return a, b, nil
}

func axisMin(bounds foundation.Bounds, axis Axis) float64 {
	if axis == AxisX {
		return bounds.Min.X
	}
	return bounds.Min.Y
}

func axisMax(bounds foundation.Bounds, axis Axis) float64 {
	if axis == AxisX {
		return bounds.Max.X
	}
	return bounds.Max.Y
}

func union(a, b foundation.Bounds) foundation.Bounds {
	return foundation.Bounds{
		Min: foundation.Vec2{X: min(a.Min.X, b.Min.X), Y: min(a.Min.Y, b.Min.Y)},
		Max: foundation.Vec2{X: max(a.Max.X, b.Max.X), Y: max(a.Max.Y, b.Max.Y)},
	}
}

func replace(layout *Fixed, removed []foundation.CellID, added []Cell) ([]Cell, error) {
	updated := make([]Cell, 0, len(layout.cells)-len(removed)+len(added))
	for _, cell := range layout.cells {
		retain := true
		for _, id := range removed {
			if id == cell.ID {
				retain = false
				break
			}
		}
		if retain {
			updated = append(updated, cell)
		}
	}
	updated = append(updated, added...)
	next, err := NewFixed(layout.bounds, updated)
	if err != nil {
		return nil, errors.Join(ErrInvalidPlan, err)
	}
	return next.Cells(), nil
}

// ChunkAlignedCut snaps a finite target position to the nearest interior
// boundary of the fixed Chunk grid. Chunk grid coordinates are based at zero.
func ChunkAlignedCut(bounds foundation.Bounds, axis Axis, desired, chunkSize float64) (float64, error) {
	if !positive(bounds) || (axis != AxisX && axis != AxisY) ||
		math.IsNaN(desired) || math.IsInf(desired, 0) || !foundation.ValidGridSize(chunkSize) {
		return 0, ErrInvalidPlan
	}
	low, high := axisMin(bounds, axis), axisMax(bounds, axis)
	lo, err := foundation.LocateGrid(foundation.Vec2{X: low}, chunkSize)
	if err != nil {
		return 0, errors.Join(ErrInvalidPlan, err)
	}
	hi, err := foundation.LocateGrid(foundation.Vec2{X: math.Nextafter(high, low)}, chunkSize)
	if err != nil {
		return 0, errors.Join(ErrInvalidPlan, err)
	}
	first, last := lo.X+1, hi.X
	if first > last {
		return 0, fmt.Errorf("%w: no interior chunk boundary", ErrInvalidPlan)
	}
	index := int64(max(float64(first), min(float64(last), math.Round(desired/chunkSize))))
	at := chunkBoundary(index, chunkSize)
	if !(low < at && at < high) {
		return 0, fmt.Errorf("%w: no representable interior chunk boundary", ErrInvalidPlan)
	}
	return at, nil
}

// ChunkOwner returns the owner when the Chunk's intersection with the world is
// nonempty and belongs entirely to one Cell.
func ChunkOwner(layout *Fixed, chunk foundation.GridCoord, chunkSize float64) (foundation.CellID, error) {
	const indexLimit = 1 << 52 // Same exact integer domain as foundation.LocateGrid.
	if layout == nil || !foundation.ValidGridSize(chunkSize) ||
		chunk.X < -indexLimit || chunk.X > indexLimit || chunk.Y < -indexLimit || chunk.Y > indexLimit {
		return "", ErrInvalidPlan
	}
	lo := foundation.Vec2{
		X: max(layout.bounds.Min.X, chunkBoundary(chunk.X, chunkSize)),
		Y: max(layout.bounds.Min.Y, chunkBoundary(chunk.Y, chunkSize)),
	}
	hi := foundation.Vec2{
		X: min(layout.bounds.Max.X, chunkBoundary(chunk.X+1, chunkSize)),
		Y: min(layout.bounds.Max.Y, chunkBoundary(chunk.Y+1, chunkSize)),
	}
	if !lo.Valid() || !hi.Valid() || lo.X >= hi.X || lo.Y >= hi.Y {
		return "", fmt.Errorf("%w: chunk is outside the world", ErrInvalidPlan)
	}
	id, ok := layout.Locate(lo)
	if !ok || !layout.byID[id].Owns(foundation.Vec2{
		X: math.Nextafter(hi.X, lo.X),
		Y: math.Nextafter(hi.Y, lo.Y),
	}) {
		return "", fmt.Errorf("%w: chunk spans multiple cells", ErrInvalidPlan)
	}
	return id, nil
}

func chunkBoundary(index int64, size float64) float64 {
	boundary := float64(index) * size
	// Use the first representable point at or above the exact grid edge.
	if math.FMA(-float64(index), size, boundary) < 0 {
		boundary = math.Nextafter(boundary, math.Inf(1))
	}
	return boundary
}
