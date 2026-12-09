package v1

import (
	"context"
	"math"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
)

// committedChunkGrid identifies an exact alignment between the physical grid
// and one level of the committed Space tile index. Power-of-two Chunk sizes
// ensure that every supported physical split is representable without rounding.
func committedChunkGrid(bounds foundation.Bounds, size float64, depth uint8) (foundation.GridCoord, uint8, bool) {
	if depth == 0 || !foundation.ValidGridSize(size) || !spatial.ValidTileGrid(bounds, depth) {
		return foundation.GridCoord{}, 0, false
	}
	fraction, _ := math.Frexp(size)
	if fraction != 0.5 {
		return foundation.GridCoord{}, 0, false
	}
	first, err := foundation.LocateGrid(bounds.Min, size)
	if err != nil || exactChunkCorner(first.X, first.Y, size) != bounds.Min {
		return foundation.GridCoord{}, 0, false
	}
	for level := uint8(0); level <= depth; level++ {
		side := int64(1) << level
		last := foundation.GridCoord{X: first.X + side - 1, Y: first.Y + side - 1}
		if last.Valid() && exactChunkCorner(last.X+1, last.Y+1, size) == bounds.Max {
			return first, level, true
		}
	}
	return foundation.GridCoord{}, 0, false
}

func exactChunkCorner(x, y int64, size float64) foundation.Vec2 {
	return foundation.Vec2{X: float64(x) * size, Y: float64(y) * size}
}

func SupportsCommittedChunkPopulation(bounds foundation.Bounds, size float64, depth uint8) bool {
	_, _, ok := committedChunkGrid(bounds, size, depth)
	return ok
}

// ReadCommittedChunkPopulations reads an aligned physical window from one
// materialized storage revision, with no query-time visits to entity records.
func ReadCommittedChunkPopulations(ctx context.Context, w foundation.WorldID, space Space, instance string,
	window ChunkPopulationWindow, read func(context.Context, TileQuery) (SpatialTilePage, error),
) (ChunkPopulationPage, error) {
	if !window.valid() {
		return ChunkPopulationPage{}, ErrBadQuery
	}
	first, level, ok := committedChunkGrid(space.Bounds, space.ChunkSize, space.SpatialTileDepth)
	if !ok {
		return ChunkPopulationPage{}, ErrUnsupported
	}
	x, y := window.X-first.X, window.Y-first.Y
	side := int64(1) << level
	if x < 0 || y < 0 || x+int64(window.Width) > side || y+int64(window.Height) > side {
		return ChunkPopulationPage{}, ErrNotFound
	}
	query := TileQuery{World: w, Space: space.ID, Committed: true, Level: level, X: uint16(x), Y: uint16(y),
		Width: uint16(window.Width), Height: uint16(window.Height)}
	page, err := read(ctx, query)
	if err != nil {
		return ChunkPopulationPage{}, err
	}
	if !page.Matches(query, instance) || page.Coverage != TileCoverageComplete || page.TopologyVersion != space.TopologyVersion ||
		page.WorldBounds != space.Bounds || page.StorageCluster == 0 {
		return ChunkPopulationPage{}, ErrUnavailable
	}
	out := ChunkPopulationPage{InstanceID: page.InstanceID, WorldID: w, SpaceID: space.ID,
		TopologyVersion: page.TopologyVersion, SampledAt: page.SampledAt, StorageCluster: page.StorageCluster,
		StorageRevision: page.Revision, Chunks: make([]ChunkPopulationWindowRow, len(page.Tiles))}
	for i, tile := range page.Tiles {
		x, y := first.X+int64(tile.X), first.Y+int64(tile.Y)
		bounds := foundation.Bounds{Min: exactChunkCorner(x, y, space.ChunkSize), Max: exactChunkCorner(x+1, y+1, space.ChunkSize)}
		if tile.Bounds != bounds {
			return ChunkPopulationPage{}, ErrUnavailable
		}
		out.Chunks[i] = ChunkPopulationWindowRow{X: x, Y: y, Bounds: bounds, LogicalCount: tile.LogicalCount}
	}
	return out, ctx.Err()
}
