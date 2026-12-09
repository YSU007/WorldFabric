package studio

import (
	"context"
	"slices"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (c *Cluster) WorldOverview(ctx context.Context, world foundation.WorldID) (v1.WorldOverview, error) {
	return c.worldOverview(ctx, world, "")
}

func (c productionClusterScope) WorldOverview(ctx context.Context, world foundation.WorldID) (v1.WorldOverview, error) {
	return c.worldOverview(ctx, world, c.instance)
}

func (c *Cluster) worldOverview(ctx context.Context, world foundation.WorldID, instance string) (v1.WorldOverview, error) {
	roster, err := c.tileRoster(ctx, instance)
	if err != nil {
		return v1.WorldOverview{}, err
	}
	caps := clusterCapabilities(roster)
	if caps.WorldID != world {
		return v1.WorldOverview{}, v1.ErrForbidden
	}
	if !slices.Contains(caps.Queries, v1.WorldOverviewQuery) {
		return v1.WorldOverview{}, v1.ErrUnsupported
	}
	space := caps.Spaces[0]
	committed := slices.Contains(caps.Queries, v1.CommittedSpatialTilesQuery)
	query := v1.TileQuery{World: world, Space: space.ID, Width: 1, Height: 1, Committed: committed,
		GroupCells: committed && slices.Contains(caps.Queries, v1.SpatialCellCountsQuery)}
	page, sampleErr := c.spatialTiles(ctx, query, caps.InstanceID)
	if sampleErr != nil && query.GroupCells && ctx.Err() == nil {
		query.GroupCells = false // A compatible provider can still report the complete root population.
		page, sampleErr = c.spatialTiles(ctx, query, caps.InstanceID)
	}
	if ctx.Err() != nil {
		return v1.WorldOverview{}, ctx.Err()
	}
	if sampleErr != nil {
		page = v1.SpatialTilePage{}
	}
	return v1.WorldOverviewFromRoot(world, space.ID, caps.InstanceID, page), nil
}
