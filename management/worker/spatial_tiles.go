package worker

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/internal/meshreplica"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) SpatialTiles(ctx context.Context, q v1.TileQuery) (v1.SpatialTilePage, error) {
	if q.Population != "" && !q.Committed {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	if err := q.Validate(); err != nil {
		return v1.SpatialTilePage{}, err
	}
	if !q.Committed && (q.Kind != "" || q.GroupKind) {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	if q.World != b.id.World || q.Space != b.id.Space || q.Worker != "" && q.Worker != b.id.Worker {
		return v1.SpatialTilePage{}, v1.ErrNotFound
	}
	if q.Committed {
		return b.readCommittedTiles(ctx, q)
	}
	if q.Level > b.node.SpatialTileDepth() {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	page, err := b.node.InspectSpatialTiles(ctx, q.Window())
	if err != nil {
		switch {
		case errors.Is(err, spatial.ErrTilesDisabled):
			return v1.SpatialTilePage{}, v1.ErrUnsupported
		case errors.Is(err, spatial.ErrTileRange):
			return v1.SpatialTilePage{}, v1.ErrBadQuery
		case errors.Is(err, spatial.ErrTileBudget):
			return v1.SpatialTilePage{}, v1.ErrBudget
		case errors.Is(err, meshreplica.ErrInvalidFeed):
			return v1.SpatialTilePage{}, v1.ErrUnavailable
		default:
			return v1.SpatialTilePage{}, inspectError(err)
		}
	}
	out := v1.SpatialTilePage{
		InstanceID: b.id.Incarnation, WorldID: q.World, SpaceID: q.Space, Level: q.Level, WorldBounds: page.Bounds,
		TopologyVersion: page.TopologyVersion, Revision: page.Revision, ProjectedCount: page.EntityCount,
		SampledAt: page.SampledAt, Coverage: v1.TileCoverageWorker, Consistency: v1.TileConsistencyPublication,
		Sources: []v1.SpatialTileSource{{WorkerID: b.id.Worker, InstanceID: b.id.Incarnation, Revision: page.Revision,
			Publication: page.Sequence, SampledAt: page.SampledAt}},
		Tiles: make([]v1.SpatialTile, len(page.Tiles)),
	}
	for i, tile := range page.Tiles {
		out.Tiles[i] = v1.SpatialTile{X: tile.X, Y: tile.Y, Bounds: tile.Bounds, ProjectedCount: tile.Entities}
	}
	return out, nil
}

func (b *Backend) WorldOverview(ctx context.Context, world foundation.WorldID) (v1.WorldOverview, error) {
	if world != b.id.World {
		return v1.WorldOverview{}, v1.ErrNotFound
	}
	if b.committedTiles == nil {
		return v1.WorldOverview{}, v1.ErrUnsupported
	}
	query := v1.TileQuery{World: world, Space: b.id.Space, Width: 1, Height: 1, Committed: true, GroupCells: true}
	page, err := b.SpatialTiles(ctx, query)
	if errors.Is(err, v1.ErrUnsupported) && ctx.Err() == nil {
		query.GroupCells = false
		page, err = b.SpatialTiles(ctx, query)
	}
	if ctx.Err() != nil {
		return v1.WorldOverview{}, ctx.Err()
	}
	if err != nil {
		page = v1.SpatialTilePage{}
	}
	return v1.WorldOverviewFromRoot(world, b.id.Space, b.id.Incarnation, page), nil
}

// EnableCommittedTiles starts the optional materialization for this listener.
// A single nominated Worker can supply it to the whole Management connection.
func (b *Backend) EnableCommittedTiles(ctx context.Context) (func(context.Context) error, error) {
	startup, done := context.WithTimeout(ctx, 2*time.Second)
	defer done()
	observer, err := b.node.OpenCommittedTileObserver(startup)
	if err != nil {
		return nil, err
	}
	b.committedTiles = observer
	lifetime, stop := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		observer.Run(lifetime)
	}()
	return func(ctx context.Context) error {
		stop()
		select {
		case <-stopped:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

func (b *Backend) readCommittedTiles(ctx context.Context, q v1.TileQuery) (v1.SpatialTilePage, error) {
	if b.committedTiles == nil || q.Population == v1.TileCommittedPositionMovers && !b.committedTiles.TracksPlannedMoves() {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	page, err := b.committedTiles.Read(ctx, q.Window(), authority.CommittedTileSelection{
		Authority: q.AuthorityNode, Kind: q.Kind, GroupAuthority: q.GroupAuthority, RegionalAuthority: q.RegionalAuthority, GroupKind: q.GroupKind, GroupCells: q.GroupCells, GroupTimers: q.GroupTimers, Movers: q.Population == v1.TileCommittedMovers,
		PlanMovers: q.Population == v1.TileCommittedPositionMovers,
	})
	if err != nil {
		switch {
		case errors.Is(err, spatial.ErrTileKind):
			return v1.SpatialTilePage{}, v1.ErrUnsupported
		case errors.Is(err, spatial.ErrTileBudget):
			return v1.SpatialTilePage{}, v1.ErrBudget
		case errors.Is(err, spatial.ErrTileRange):
			return v1.SpatialTilePage{}, v1.ErrBadQuery
		case errors.Is(err, authority.ErrPlacementSnapshot), errors.Is(err, authority.ErrFrozen),
			errors.Is(err, authoritykv.ErrSnapshotCompacted), errors.Is(err, authoritykv.ErrUnavailable):
			return v1.SpatialTilePage{}, v1.ErrUnavailable
		default:
			return v1.SpatialTilePage{}, inspectError(err)
		}
	}
	if q.GroupCells && len(page.CellPopulations) == 0 {
		return v1.SpatialTilePage{}, v1.ErrUnsupported
	}
	out := v1.SpatialTilePage{
		InstanceID: b.id.Incarnation, WorldID: q.World, SpaceID: q.Space, Level: q.Level, WorldBounds: page.Bounds,
		TopologyVersion: page.TopologyVersion, Revision: uint64(page.StorageRevision), LogicalCount: page.EntityCount,
		PlannedMovers: page.PlannedMovers, CommittedMovers: page.CommittedMovers,
		AuthorityNode: q.AuthorityNode, EntityKind: q.Kind, Population: q.Population, RegionalPersistentTimers: page.RegionalTimers, StorageCluster: page.StorageCluster, SampledAt: page.SampledAt,
		Coverage: v1.TileCoverageComplete, Consistency: v1.TileConsistencyCommitted,
		Sources: []v1.SpatialTileSource{{WorkerID: b.id.Worker, InstanceID: b.id.Incarnation,
			Revision: uint64(page.StorageRevision), SampledAt: page.SampledAt}},
		Tiles: make([]v1.SpatialTile, len(page.Tiles)),
	}
	if len(page.CellPopulations) != 0 {
		out.CellPopulations = make([]v1.WorldCellPopulation, 0, len(page.CellPopulations))
		out.PersistentTimers = &v1.WorldPersistentTimerPopulation{Cells: make([]v1.WorldCellPersistentTimers, 0, len(page.CellPopulations))}
		for _, cell := range page.CellPopulations {
			out.PersistentTimers.Total += cell.PersistentTimers
			out.PersistentTimers.Cells = append(out.PersistentTimers.Cells, v1.WorldCellPersistentTimers{
				Cell: cell.Cell, Count: cell.PersistentTimers,
			})
			out.CellPopulations = append(out.CellPopulations, v1.WorldCellPopulation{
				Cell: cell.Cell, Worker: cell.Worker, SpatialCount: cell.Spatial, AuthorityCount: cell.Authority,
			})
		}
	}
	if q.GroupKind {
		out.KindCounts = &v1.SpatialTileKindCounts{Kinds: make([]v1.SpatialTileKindCount, 0, len(page.KindCounts)), Other: page.OtherKinds}
		for kind, count := range page.KindCounts {
			out.KindCounts.Kinds = append(out.KindCounts.Kinds, v1.SpatialTileKindCount{Kind: kind, Count: count})
		}
		slices.SortFunc(out.KindCounts.Kinds, func(left, right v1.SpatialTileKindCount) int {
			return cmp.Compare(left.Kind, right.Kind)
		})
	}
	if q.RegionalAuthority {
		out.AuthorityCountsScope = v1.AuthorityCountTileWindow
	}
	if q.GroupAuthority {
		out.AuthorityCounts = tileNodeDistribution(page.AuthorityCounts)
	}
	if page.SpatialWorkerCounts != nil {
		out.SpatialWorkerCounts = &v1.SpatialTileWorkerCounts{Workers: tileNodeDistribution(page.SpatialWorkerCounts)}
	}
	for i, tile := range page.Tiles {
		out.Tiles[i] = v1.SpatialTile{X: tile.X, Y: tile.Y, Bounds: tile.Bounds, LogicalCount: tile.Entities}
	}
	return out, nil
}

func tileNodeDistribution(counts map[foundation.NodeID]uint64) []v1.SpatialAuthorityCount {
	result := make([]v1.SpatialAuthorityCount, 0, len(counts))
	for node, count := range counts {
		result = append(result, v1.SpatialAuthorityCount{NodeID: node, Count: count})
	}
	slices.SortFunc(result, func(left, right v1.SpatialAuthorityCount) int { return cmp.Compare(left.NodeID, right.NodeID) })
	return result
}
