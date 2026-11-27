package partition

import (
	"fmt"

	"distributed_world_engine/engine/foundation"
)

// ChunkAssignment assigns an integer rectangle to a Cell. Max excludes the
// upper Chunk coordinates. Map data keys are independent of the assignment.
type ChunkAssignment struct {
	Cell     foundation.CellID
	Min, Max foundation.GridCoord
}

// NewChunkAligned derives a fixed topology from contiguous Chunk rectangles.
// Edge chunks can be clipped by the world boundary.
func NewChunkAligned(bounds foundation.Bounds, assignments []ChunkAssignment, chunkSize float64) (*Fixed, error) {
	const indexLimit = 1 << 52 // Same exact integer domain as foundation.LocateGrid.
	if !positive(bounds) || !foundation.ValidGridSize(chunkSize) {
		return nil, ErrInvalidPlan
	}
	cells := make([]Cell, 0, len(assignments))
	for _, assignment := range assignments {
		lo, hi := assignment.Min, assignment.Max
		if lo.X < -indexLimit || lo.Y < -indexLimit || hi.X > indexLimit+1 || hi.Y > indexLimit+1 ||
			lo.X >= hi.X || lo.Y >= hi.Y {
			return nil, fmt.Errorf("%w: invalid Chunk assignment for %q", ErrInvalidPlan, assignment.Cell)
		}
		cellBounds := foundation.Bounds{
			Min: foundation.Vec2{
				X: max(bounds.Min.X, chunkBoundary(lo.X, chunkSize)),
				Y: max(bounds.Min.Y, chunkBoundary(lo.Y, chunkSize)),
			},
			Max: foundation.Vec2{
				X: min(bounds.Max.X, chunkBoundary(hi.X, chunkSize)),
				Y: min(bounds.Max.Y, chunkBoundary(hi.Y, chunkSize)),
			},
		}
		cells = append(cells, Cell{ID: assignment.Cell, Bounds: cellBounds})
	}
	layout, err := NewFixed(bounds, cells)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidPlan, err)
	}
	return layout, nil
}
