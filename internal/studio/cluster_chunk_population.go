package studio

import (
	"context"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (c *Cluster) ChunkPopulations(ctx context.Context, w foundation.WorldID, s foundation.SpaceID,
	window v1.ChunkPopulationWindow,
) (v1.ChunkPopulationPage, error) {
	return c.chunkPopulations(ctx, w, s, window, "")
}

func (c productionClusterScope) ChunkPopulations(ctx context.Context, w foundation.WorldID, s foundation.SpaceID,
	window v1.ChunkPopulationWindow,
) (v1.ChunkPopulationPage, error) {
	return c.chunkPopulations(ctx, w, s, window, c.instance)
}

func (c *Cluster) chunkPopulations(ctx context.Context, w foundation.WorldID, s foundation.SpaceID,
	window v1.ChunkPopulationWindow, instance string,
) (v1.ChunkPopulationPage, error) {
	roster, err := c.tileRoster(ctx, instance)
	if err != nil {
		return v1.ChunkPopulationPage{}, err
	}
	space := roster[0].Spaces[0]
	if w != roster[0].WorldID || s != space.ID {
		return v1.ChunkPopulationPage{}, v1.ErrNotFound
	}
	space.SpatialTileDepth = committedTileDepth(roster)
	instance = clusterID(roster)
	return v1.ReadCommittedChunkPopulations(ctx, w, space, instance, window, func(ctx context.Context, query v1.TileQuery) (v1.SpatialTilePage, error) {
		page, err := c.committedSpatialTiles(ctx, query, roster)
		page.InstanceID = instance
		return page, err
	})
}
