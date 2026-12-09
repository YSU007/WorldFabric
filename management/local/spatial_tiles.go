package local

import (
	"context"
	"errors"

	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) SpatialTiles(ctx context.Context, q v1.TileQuery) (v1.SpatialTilePage, error) {
	if err := q.Validate(); err != nil {
		return v1.SpatialTilePage{}, err
	}
	if q.Worker != "" || q.Committed {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	space, err := b.space(q.World, q.Space)
	if err != nil {
		return v1.SpatialTilePage{}, err
	}
	var snapshot world.SpatialTileSnapshot
	if q.Population == v1.TileScheduledMovers {
		snapshot, err = space.InspectSpatialMoverTiles(ctx, q.Window())
	} else if q.Population == v1.TileScheduledPositionMovers {
		snapshot, err = space.InspectSpatialPlanMoverTiles(ctx, q.Window())
	} else if q.GroupKind {
		snapshot, err = space.InspectSpatialTileKinds(ctx, q.Window())
	} else {
		snapshot, err = space.InspectSpatialTileKind(ctx, q.Window(), q.Kind)
	}
	if err != nil {
		switch {
		case errors.Is(err, world.ErrSpatialTilesDisabled), errors.Is(err, world.ErrSpatialTileKind), q.Level > space.SpatialTileDepth():
			return v1.SpatialTilePage{}, v1.ErrUnsupported
		case errors.Is(err, world.ErrSpatialTileRange):
			return v1.SpatialTilePage{}, v1.ErrBadQuery
		case errors.Is(err, world.ErrSpatialTileBudget):
			return v1.SpatialTilePage{}, v1.ErrBudget
		default:
			return v1.SpatialTilePage{}, err
		}
	}
	out := v1.SpatialTilePage{
		InstanceID: b.instance, WorldID: q.World, SpaceID: q.Space, Level: q.Level, EntityKind: q.Kind, Population: q.Population, WorldBounds: snapshot.Bounds,
		TopologyVersion: snapshot.TopologyVersion, Revision: snapshot.Revision, LogicalCount: snapshot.EntityCount,
		SampledAt: snapshot.SampledAt, Coverage: v1.TileCoverageComplete, Consistency: v1.TileConsistencySpace,
		Tiles: make([]v1.SpatialTile, len(snapshot.Tiles)),
	}
	if count := snapshot.KindCounts; count != nil {
		out.KindCounts = &v1.SpatialTileKindCounts{Kinds: make([]v1.SpatialTileKindCount, len(count.Kinds)), Other: count.Other}
		for index, group := range count.Kinds {
			out.KindCounts.Kinds[index] = v1.SpatialTileKindCount{Kind: group.Kind, Count: group.Entities}
		}
	}
	for i, tile := range snapshot.Tiles {
		out.Tiles[i] = v1.SpatialTile{X: tile.X, Y: tile.Y, Bounds: tile.Bounds, LogicalCount: tile.Entities}
	}
	return out, nil
}
