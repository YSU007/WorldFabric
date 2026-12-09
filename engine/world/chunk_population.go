package world

import (
	"context"
	"math"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/ctxlock"
)

const MaxChunkPopulationWindow = 64

// ChunkPopulation is the bounded sample of logical entities positioned in one
// map Chunk. A Chunk may contain entities without a materialized map record.
type ChunkPopulation struct {
	Bounds          foundation.Bounds
	TopologyVersion uint64
	LogicalCount    uint64
	SampledAt       time.Time
}

type ChunkPopulationRow struct {
	Coordinate   foundation.GridCoord
	Bounds       foundation.Bounds
	LogicalCount uint64
}

type ChunkPopulationPage struct {
	TopologyVersion uint64
	SampledAt       time.Time
	Chunks          []ChunkPopulationRow
}

func (s *Space) InspectChunkPopulation(ctx context.Context, id ChunkID) (ChunkPopulation, error) {
	page, err := s.InspectChunkPopulations(ctx, id, 1, 1)
	if err != nil {
		return ChunkPopulation{}, err
	}
	chunk := page.Chunks[0]
	return ChunkPopulation{Bounds: chunk.Bounds, LogicalCount: chunk.LogicalCount,
		TopologyVersion: page.TopologyVersion, SampledAt: page.SampledAt}, nil
}

// InspectChunkPopulations counts real placements for a bounded row-major Chunk
// window. Its Cell queries share one topology sample and inspection work allowance.
func (s *Space) InspectChunkPopulations(ctx context.Context, first ChunkID, width, height int) (ChunkPopulationPage, error) {
	if width < 1 || height < 1 || width > MaxChunkPopulationWindow/height {
		return ChunkPopulationPage{}, spatial.ErrQueryBudget
	}
	last := first
	if !first.GridCoord.Valid() {
		return ChunkPopulationPage{}, ErrChunkScope
	}
	last.X += int64(width - 1)
	last.Y += int64(height - 1)
	if !s.ownsChunk(first) || !s.ownsChunk(last) {
		return ChunkPopulationPage{}, ErrChunkScope
	}

	size := s.config.ChunkSize
	rows := make([]ChunkPopulationRow, width*height)
	for i := range rows {
		coordinate := foundation.GridCoord{X: first.X + int64(i%width), Y: first.Y + int64(i/width)}
		bounds := s.clipChunkWindow(float64(coordinate.X)*size, float64(coordinate.Y)*size,
			float64(coordinate.X+1)*size, float64(coordinate.Y+1)*size)
		if !bounds.Valid() || !bounds.Owns(bounds.Min) {
			return ChunkPopulationPage{}, ErrInspectionQuery
		}
		rows[i] = ChunkPopulationRow{Coordinate: coordinate, Bounds: bounds}
	}

	// Rounded products can lie one representable coordinate inside their
	// mathematical edge. Include adjacent points and use ChunkAt's locator
	// to assign each candidate to exactly one physical Chunk.
	candidates := s.clipChunkWindow(
		math.Nextafter(float64(first.X)*size, math.Inf(-1)), math.Nextafter(float64(first.Y)*size, math.Inf(-1)),
		math.Nextafter(float64(last.X+1)*size, math.Inf(1)), math.Nextafter(float64(last.Y+1)*size, math.Inf(1)))
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return ChunkPopulationPage{}, err
	}
	defer s.mu.RUnlock()
	if len(s.cells) > maxInspectionCells {
		return ChunkPopulationPage{}, spatial.ErrQueryBudget
	}

	remaining := maxInspectionWork
	visit := func(entity foundation.EntityID) {
		coordinate, err := foundation.LocateGrid(s.entities[entity].record.Position(), size)
		x, y := coordinate.X-first.X, coordinate.Y-first.Y
		if err == nil && x >= 0 && x < int64(width) && y >= 0 && y < int64(height) {
			rows[int(y)*width+int(x)].LogicalCount++
		}
	}
	for _, cell := range s.topology.layout.Intersect(nil, candidates) {
		index, ok := s.cells[cell].real.(spatial.BoundedIndex)
		if !ok {
			return ChunkPopulationPage{}, ErrInspectionIndex
		}
		if err := index.VisitBounds(ctx, candidates, &remaining, visit); err != nil {
			return ChunkPopulationPage{}, err
		}
	}
	return ChunkPopulationPage{TopologyVersion: s.topology.version, SampledAt: time.Now().UTC(), Chunks: rows}, ctx.Err()
}

func (s *Space) clipChunkWindow(minX, minY, maxX, maxY float64) foundation.Bounds {
	world := s.config.Bounds
	return foundation.Bounds{
		Min: foundation.Vec2{X: max(world.Min.X, minX), Y: max(world.Min.Y, minY)},
		Max: foundation.Vec2{X: min(world.Max.X, maxX), Y: min(world.Max.Y, maxY)},
	}
}
