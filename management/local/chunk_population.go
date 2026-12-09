package local

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) ChunkPopulation(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID,
	grid foundation.GridCoord,
) (v1.ChunkPopulation, error) {
	space, err := b.space(worldID, spaceID)
	if err != nil {
		return v1.ChunkPopulation{}, err
	}
	query, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	population, err := space.InspectChunkPopulation(query, world.ChunkID{World: worldID, Space: spaceID, GridCoord: grid})
	if errors.Is(err, world.ErrChunkScope) {
		return v1.ChunkPopulation{}, v1.ErrNotFound
	}
	if err != nil {
		return v1.ChunkPopulation{}, normalize(err)
	}
	return v1.ChunkPopulation{
		InstanceID: b.instance, WorldID: worldID, SpaceID: spaceID, X: grid.X, Y: grid.Y,
		Bounds: population.Bounds, TopologyVersion: population.TopologyVersion,
		LogicalCount: population.LogicalCount, SampledAt: population.SampledAt,
	}, nil
}

func (b *Backend) ChunkPopulations(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID,
	window v1.ChunkPopulationWindow,
) (v1.ChunkPopulationPage, error) {
	space, err := b.space(worldID, spaceID)
	if err != nil {
		return v1.ChunkPopulationPage{}, err
	}
	query, stop := context.WithTimeout(ctx, 20*time.Millisecond)
	defer stop()
	first := world.ChunkID{World: worldID, Space: spaceID, GridCoord: foundation.GridCoord{X: window.X, Y: window.Y}}
	page, err := space.InspectChunkPopulations(query, first, window.Width, window.Height)
	if errors.Is(err, world.ErrChunkScope) {
		return v1.ChunkPopulationPage{}, v1.ErrNotFound
	}
	if err != nil {
		return v1.ChunkPopulationPage{}, normalize(err)
	}
	out := v1.ChunkPopulationPage{
		InstanceID: b.instance, WorldID: worldID, SpaceID: spaceID, TopologyVersion: page.TopologyVersion,
		SampledAt: page.SampledAt, Chunks: make([]v1.ChunkPopulationWindowRow, len(page.Chunks)),
	}
	for i, chunk := range page.Chunks {
		out.Chunks[i] = v1.ChunkPopulationWindowRow{
			X: chunk.Coordinate.X, Y: chunk.Coordinate.Y, Bounds: chunk.Bounds, LogicalCount: chunk.LogicalCount,
		}
	}
	return out, nil
}
