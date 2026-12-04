package worker

import (
	"context"
	"errors"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) InspectChunk(ctx context.Context, worldID foundation.WorldID, spaceID foundation.SpaceID,
	grid foundation.GridCoord,
) (v1.ChunkMetadata, error) {
	if worldID != b.id.World || spaceID != b.id.Space {
		return v1.ChunkMetadata{}, v1.ErrNotFound
	}
	if !b.id.Durable {
		return v1.ChunkMetadata{}, v1.ErrUnsupported
	}
	chunk, found, err := b.node.InspectChunk(ctx, world.ChunkID{World: worldID, Space: spaceID, GridCoord: grid})
	if errors.Is(err, world.ErrChunkScope) {
		return v1.ChunkMetadata{}, v1.ErrNotFound
	}
	if err != nil {
		return v1.ChunkMetadata{}, inspectError(err)
	}
	if !found {
		return v1.ChunkMetadata{}, v1.ErrNotFound
	}
	return v1.ChunkMetadata{InstanceID: b.id.Incarnation, WorldID: worldID, SpaceID: spaceID, X: grid.X, Y: grid.Y,
		Version: chunk.Version, Bytes: len(chunk.Data), Source: v1.ChunkDurableState, SampledAt: time.Now().UTC()}, nil
}
