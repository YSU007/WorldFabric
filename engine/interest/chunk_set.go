package interest

import (
	"cmp"
	"fmt"
	"slices"

	"distributed_world_engine/engine/foundation"
)

// ChunkSet selects stable grid coordinates and is independent of Cell
// ownership and topology. Coordinates use the same zero-based grid and
// half-open boundaries as foundation.LocateGrid.
func ChunkSet(size float64, coords ...foundation.GridCoord) (Region, error) {
	if !foundation.ValidGridSize(size) || len(coords) == 0 {
		return Region{}, ErrRegion
	}
	selected := make(map[foundation.GridCoord]struct{}, len(coords))
	unique := make([]foundation.GridCoord, 0, len(coords))
	for _, coord := range coords {
		if _, exists := selected[coord]; !exists {
			selected[coord] = struct{}{}
			unique = append(unique, coord)
		}
	}
	slices.SortFunc(unique, func(a, b foundation.GridCoord) int {
		if a.Y != b.Y {
			return cmp.Compare(a.Y, b.Y)
		}
		return cmp.Compare(a.X, b.X)
	})
	boxes := make([]foundation.Bounds, 0, len(unique))
	for _, coord := range unique {
		box, err := foundation.GridBounds(coord, size)
		if err != nil {
			return Region{}, fmt.Errorf("%w: chunk %v: %w", ErrRegion, coord, err)
		}
		boxes = append(boxes, box)
	}
	return Region{
		shape: chunkSet, bounds: envelope(boxes),
		detail: &regionDetail{boxes: boxes, chunks: selected, chunkSize: size},
	}, nil
}
