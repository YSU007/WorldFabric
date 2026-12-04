package local

import (
	"context"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) InspectChunk(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID,
	grid foundation.GridCoord,
) (v1.ChunkMetadata, error) {
	if err := ctx.Err(); err != nil {
		return v1.ChunkMetadata{}, err
	}
	space, err := b.space(worldID, spaceID)
	if err != nil {
		return v1.ChunkMetadata{}, err
	}
	chunk, found := space.ReadChunk(world.ChunkID{World: worldID, Space: spaceID, GridCoord: grid})
	if err := ctx.Err(); err != nil {
		return v1.ChunkMetadata{}, err
	}
	if !found {
		return v1.ChunkMetadata{}, v1.ErrNotFound
	}
	return v1.ChunkMetadata{InstanceID: b.instance, WorldID: worldID, SpaceID: spaceID, X: grid.X, Y: grid.Y,
		Version: chunk.Version, Bytes: len(chunk.Data), Source: v1.ChunkLocalState, SampledAt: time.Now().UTC()}, nil
}
