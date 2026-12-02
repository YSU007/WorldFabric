package interest

import (
	"cmp"
	"fmt"
	"slices"
	"sync"

	"distributed_world_engine/engine/foundation"
)

type chunkSelection struct {
	size   float64
	coords map[foundation.GridCoord]struct{}
	once   sync.Once
	packed *ChunkCoverage
}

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
		detail: &regionDetail{boxes: boxes, chunks: &chunkSelection{size: size, coords: selected}},
	}, nil
}

// ChunkMask selects covered grid coordinates within the closed clipping bounds.
// The coverage is validated and copied so callers can reuse the original mask.
func ChunkMask(bounds foundation.Bounds, coverage *ChunkCoverage) (Region, error) {
	if !bounds.Valid() || !coverage.Valid() {
		return Region{}, ErrRegion
	}
	return Region{shape: chunkMask, bounds: bounds, detail: &regionDetail{coverage: coverage.clone()}}, nil
}

// ChunkCoverage returns an independent mask for a packable ChunkSet or a
// ChunkMask. The mask and Region.Bounds together describe the selection.
func (r Region) ChunkCoverage() *ChunkCoverage {
	switch r.shape {
	case chunkMask:
		return r.detail.coverage.clone()
	case chunkSet:
		chunks := r.detail.chunks
		chunks.once.Do(chunks.pack)
		return chunks.packed.clone()
	default:
		return nil
	}
}

func (c *ChunkCoverage) clone() *ChunkCoverage {
	if c == nil {
		return nil
	}
	selection := *c
	selection.Bits = slices.Clone(c.Bits)
	return &selection
}

func (s *chunkSelection) pack() {
	var lo, hi foundation.GridCoord
	first := true
	for coord := range s.coords {
		if first {
			lo, hi, first = coord, coord, false
			continue
		}
		lo.X, lo.Y = min(lo.X, coord.X), min(lo.Y, coord.Y)
		hi.X, hi.Y = max(hi.X, coord.X), max(hi.Y, coord.Y)
	}
	packed, err := NewChunkCoverage(lo, hi, s.size)
	if err != nil {
		return
	}
	for coord := range s.coords {
		index := (coord.Y-lo.Y)*int64(packed.Width) + coord.X - lo.X
		packed.Bits[index/8] |= 1 << (index % 8)
	}
	s.packed = packed
}
