package slg

import (
	"context"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/interest"
)

// cameraChunkCoverage is used after the precise rectangle budget is exceeded.
// A closed viewport includes the chunks of both endpoints and every chunk
// between them. Explicit Chunk sets select only their requested coordinates.
func (g *Game) cameraChunkCoverage(ctx context.Context, selections []cameraSelection) (
	foundation.Bounds, *interest.ChunkCoverage, bool, error,
) {
	world, size := g.cameraWorldBounds(), g.config.ChunkSize
	troopCandidates := false
	visit := func(add func(lo, hi foundation.GridCoord) error) error {
		for _, selection := range selections {
			if err := ctx.Err(); err != nil {
				return err
			}
			bounds := world
			if selection.useBounds {
				bounds = intersectBounds(bounds, selection.bounds)
			}
			if !bounds.Valid() {
				continue
			}
			lo, err := foundation.LocateGrid(bounds.Min, size)
			if err != nil {
				return err
			}
			hi, err := foundation.LocateGrid(bounds.Max, size)
			if err != nil {
				return err
			}
			troopCandidates = troopCandidates || len(selection.lod.Kinds) == 0 || slices.Contains(selection.lod.Kinds, KindTroop)
			if len(selection.chunks) == 0 {
				if err := add(lo, hi); err != nil {
					return err
				}
				continue
			}
			for coord := range selection.chunks {
				if err := ctx.Err(); err != nil {
					return err
				}
				if coord.X < lo.X || coord.X > hi.X || coord.Y < lo.Y || coord.Y > hi.Y {
					continue
				}
				if err := add(coord, coord); err != nil {
					return err
				}
			}
		}
		return nil
	}

	var minChunk, maxChunk foundation.GridCoord
	found := false
	err := visit(func(lo, hi foundation.GridCoord) error {
		if !found {
			minChunk, maxChunk, found = lo, hi, true
			return nil
		}
		minChunk.X, minChunk.Y = min(minChunk.X, lo.X), min(minChunk.Y, lo.Y)
		maxChunk.X, maxChunk.Y = max(maxChunk.X, hi.X), max(maxChunk.Y, hi.Y)
		return nil
	})
	if err != nil || !found {
		return foundation.Bounds{}, nil, false, err
	}
	coverage, err := interest.NewChunkCoverage(minChunk, maxChunk, size)
	if err != nil {
		// A large or sparse extent falls back to the prior full read even
		// when the exact per-camera input is perfectly valid.
		return foundation.Bounds{}, nil, false, nil
	}
	if err := visit(coverage.Set); err != nil {
		return foundation.Bounds{}, nil, false, err
	}
	envelope := intersectBounds(world, chunkSpanBounds(minChunk, maxChunk, size))
	return envelope, coverage, troopCandidates, ctx.Err()
}
