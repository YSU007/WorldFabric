// Package partition defines the geometry of spatial partitions.
package partition

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"slices"

	"distributed_world_engine/engine/foundation"
)

// ErrInvalidLayout marks an invalid world bound or incomplete cell tiling.
var ErrInvalidLayout = errors.New("invalid fixed partition")

// Cell describes a rectangle with half-open ownership bounds.
type Cell struct {
	ID     foundation.CellID
	Bounds foundation.Bounds
}

// Fixed is an immutable, exact rectangular tiling of the world. It is safe for
// concurrent reads. Locate and Intersect scan cells in ID order.
type Fixed struct {
	bounds foundation.Bounds
	cells  []Cell
	byID   map[foundation.CellID]foundation.Bounds
}

// NewFixed accepts arbitrary rectangular tiles, including T-junctions. Tiles
// must cover the entire world exactly once under half-open ownership.
func NewFixed(bounds foundation.Bounds, cells []Cell) (*Fixed, error) {
	if !positive(bounds) {
		return nil, fmt.Errorf("%w: world has invalid extent", ErrInvalidLayout)
	}
	if len(cells) == 0 || len(cells) > (math.MaxInt/4-2)/2 {
		return nil, fmt.Errorf("%w: invalid cell count", ErrInvalidLayout)
	}
	byID := make(map[foundation.CellID]foundation.Bounds, len(cells))
	for _, cell := range cells {
		if cell.ID == "" {
			return nil, fmt.Errorf("%w: empty cell ID", ErrInvalidLayout)
		}
		if _, exists := byID[cell.ID]; exists {
			return nil, fmt.Errorf("%w: duplicate cell %q", ErrInvalidLayout, cell.ID)
		}
		if !positive(cell.Bounds) || !bounds.Contains(cell.Bounds.Min) || !bounds.Contains(cell.Bounds.Max) {
			return nil, fmt.Errorf("%w: cell %q has invalid extent", ErrInvalidLayout, cell.ID)
		}
		byID[cell.ID] = cell.Bounds
	}
	if err := validateCoverage(bounds, cells); err != nil {
		return nil, err
	}
	ordered := slices.Clone(cells)
	slices.SortFunc(ordered, func(a, b Cell) int { return cmp.Compare(a.ID, b.ID) })
	return &Fixed{bounds: bounds, cells: ordered, byID: byID}, nil
}

func positive(b foundation.Bounds) bool {
	return b.Valid() && b.Min.X < b.Max.X && b.Min.Y < b.Max.Y
}

// Locate resolves a point real owner. The world's maximum edges are excluded.
func (f *Fixed) Locate(pos foundation.Vec2) (foundation.CellID, bool) {
	if !f.bounds.Owns(pos) {
		return "", false
	}
	for _, cell := range f.cells {
		if cell.Bounds.Owns(pos) {
			return cell.ID, true
		}
	}
	return "", false
}

// Intersect appends, in ID order, cells containing any point in the closed
// query rectangle. A contact exclusively on a cell's maximum edge is excluded.
func (f *Fixed) Intersect(dst []foundation.CellID, query foundation.Bounds) []foundation.CellID {
	if !query.Valid() {
		return dst
	}
	for _, cell := range f.cells {
		b := cell.Bounds
		if query.Max.X >= b.Min.X && query.Min.X < b.Max.X &&
			query.Max.Y >= b.Min.Y && query.Min.Y < b.Max.Y {
			dst = append(dst, cell.ID)
		}
	}
	return dst
}

// Neighbors appends the IDs of cells sharing a positive-length boundary
// segment in ID order. A corner alone is excluded. The boolean reports
// whether the requested Cell exists.
func (f *Fixed) Neighbors(dst []foundation.CellID, id foundation.CellID) ([]foundation.CellID, bool) {
	bounds, ok := f.BoundsOf(id)
	if !ok {
		return dst, false
	}
	for _, cell := range f.cells {
		b := cell.Bounds
		vertical := (bounds.Max.X == b.Min.X || b.Max.X == bounds.Min.X) &&
			max(bounds.Min.Y, b.Min.Y) < min(bounds.Max.Y, b.Max.Y)
		horizontal := (bounds.Max.Y == b.Min.Y || b.Max.Y == bounds.Min.Y) &&
			max(bounds.Min.X, b.Min.X) < min(bounds.Max.X, b.Max.X)
		if vertical || horizontal {
			dst = append(dst, cell.ID)
		}
	}
	return dst, true
}

func (f *Fixed) BoundsOf(id foundation.CellID) (foundation.Bounds, bool) {
	bounds, ok := f.byID[id]
	return bounds, ok
}

// Cells returns a copy of the tiles in ID order.
func (f *Fixed) Cells() []Cell {
	return slices.Clone(f.cells)
}

type edge struct {
	x, minY, maxY float64
	delta         int
}

// Sweep vertical edges. Within a slab the compressed y intervals must all
// have exactly one owner. Comparing endpoints avoids float area and width
// arithmetic, including for finite coordinates whose distance would overflow.
func validateCoverage(bounds foundation.Bounds, cells []Cell) error {
	edges := make([]edge, 0, 2*len(cells))
	ys := make([]float64, 0, 2*len(cells)+2)
	ys = append(ys, bounds.Min.Y, bounds.Max.Y)
	for _, cell := range cells {
		b := cell.Bounds
		edges = append(edges,
			edge{x: b.Min.X, minY: b.Min.Y, maxY: b.Max.Y, delta: 1},
			edge{x: b.Max.X, minY: b.Min.Y, maxY: b.Max.Y, delta: -1})
		ys = append(ys, b.Min.Y, b.Max.Y)
	}
	slices.Sort(ys)
	ys = slices.Compact(ys)
	slices.SortFunc(edges, func(a, b edge) int { return cmp.Compare(a.x, b.x) })

	coverage := make(coverageTree, 4*(len(ys)-1))
	previousX := bounds.Min.X
	for _, e := range edges {
		if e.x > previousX {
			if err := coverage.validateSlab(previousX, e.x); err != nil {
				return err
			}
			previousX = e.x
		}
		lo, _ := slices.BinarySearch(ys, e.minY)
		hi, _ := slices.BinarySearch(ys, e.maxY)
		coverage.add(1, 0, len(ys)-1, lo, hi, e.delta)
	}
	if previousX < bounds.Max.X {
		return coverage.validateSlab(previousX, bounds.Max.X)
	}
	return nil
}

type coverageInterval struct {
	minimum, maximum int
	delta            int
}

type coverageTree []coverageInterval

func (t coverageTree) validateSlab(minX, maxX float64) error {
	coverage := t[1]
	if coverage.minimum < 1 {
		return fmt.Errorf("%w: gap between x=%g and x=%g", ErrInvalidLayout, minX, maxX)
	}
	if coverage.maximum > 1 {
		return fmt.Errorf("%w: overlap between x=%g and x=%g", ErrInvalidLayout, minX, maxX)
	}
	return nil
}

// add changes the coverage of [from,to) in the current interval [lo,hi).
// Delta is the common coverage contributed by intervals encompassing the node.
func (t coverageTree) add(node, lo, hi, from, to, delta int) {
	current := &t[node]
	if from <= lo && hi <= to {
		current.delta += delta
		current.minimum += delta
		current.maximum += delta
		return
	}
	mid := lo + (hi-lo)/2
	left, right := node*2, node*2+1
	if from < mid {
		t.add(left, lo, mid, from, to, delta)
	}
	if to > mid {
		t.add(right, mid, hi, from, to, delta)
	}
	current.minimum = current.delta + min(t[left].minimum, t[right].minimum)
	current.maximum = current.delta + max(t[left].maximum, t[right].maximum)
}
