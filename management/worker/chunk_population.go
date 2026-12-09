package worker

import (
	"context"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) ChunkPopulations(ctx context.Context, w foundation.WorldID, s foundation.SpaceID,
	window v1.ChunkPopulationWindow,
) (v1.ChunkPopulationPage, error) {
	if w != b.id.World || s != b.id.Space {
		return v1.ChunkPopulationPage{}, v1.ErrNotFound
	}
	if b.committedTiles == nil {
		return v1.ChunkPopulationPage{}, v1.ErrUnsupported
	}
	top, err := b.node.InspectionTopology(ctx)
	if err != nil {
		return v1.ChunkPopulationPage{}, inspectError(err)
	}
	space := v1.Space{ID: s, Bounds: top.Bounds, TopologyVersion: top.Version, ChunkSize: b.id.ChunkSize,
		SpatialTileDepth: b.committedTiles.Depth()}
	return v1.ReadCommittedChunkPopulations(ctx, w, space, b.id.Incarnation, window, b.readCommittedTiles)
}
