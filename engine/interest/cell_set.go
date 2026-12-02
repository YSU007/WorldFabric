package interest

import (
	"fmt"
	"math"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
)

// CellSet is the union of selected Cells' spatial footprints in one layout
// snapshot. Define a new Region to follow Cell IDs through topology changes.
// The region uses the same half-open ownership as the layout.
func CellSet(layout *partition.Fixed, ids ...foundation.CellID) (Region, error) {
	if layout == nil || len(ids) == 0 {
		return Region{}, ErrRegion
	}
	selected := slices.Clone(ids)
	slices.Sort(selected)
	selected = slices.Compact(selected)
	cells := make([]foundation.Bounds, 0, len(selected))
	var bounds foundation.Bounds
	for i, id := range selected {
		cell, ok := layout.BoundsOf(id)
		if !ok {
			return Region{}, fmt.Errorf("%w: unknown cell %q", ErrRegion, id)
		}
		// Use the greatest representable position inside each open edge. This
		// lets the existing inclusive spatial and wire queries use the same set.
		cell.Max.X = math.Nextafter(cell.Max.X, cell.Min.X)
		cell.Max.Y = math.Nextafter(cell.Max.Y, cell.Min.Y)
		cells = append(cells, cell)
		if i == 0 {
			bounds = cell
			continue
		}
		bounds.Min.X = min(bounds.Min.X, cell.Min.X)
		bounds.Min.Y = min(bounds.Min.Y, cell.Min.Y)
		bounds.Max.X = max(bounds.Max.X, cell.Max.X)
		bounds.Max.Y = max(bounds.Max.Y, cell.Max.Y)
	}
	return Region{shape: cellSet, bounds: bounds, detail: &regionDetail{cells: cells}}, nil
}

// CellBounds returns a copy of the closed query boxes of a CellSet, in CellID
// order, or nil for other shapes.
func (r Region) CellBounds() []foundation.Bounds {
	if r.shape != cellSet {
		return nil
	}
	return slices.Clone(r.detail.cells)
}
