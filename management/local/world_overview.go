package local

import (
	"context"
	"errors"
	"math"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func (b *Backend) WorldOverview(ctx context.Context, world foundation.WorldID) (v1.WorldOverview, error) {
	if world != b.world.ID() {
		return v1.WorldOverview{}, v1.ErrNotFound
	}
	ids := b.world.SpaceIDs()
	if len(ids) > v1.MaxWorldOverviewSpaces {
		return v1.WorldOverview{}, v1.ErrBudget
	}
	result := v1.WorldOverview{
		InstanceID: b.instance, WorldID: world, Consistency: v1.WorldOverviewSamples, Coverage: v1.TileCoverageComplete,
		Spaces: make([]v1.WorldSpaceSample, 0, len(ids)), MissingSpaces: []foundation.SpaceID{},
	}
	for _, id := range ids {
		space, _ := b.world.Space(id)
		sampleContext, stop := context.WithTimeout(ctx, 20*time.Millisecond)
		sample, err := space.InspectPopulation(sampleContext)
		stop()
		if ctx.Err() != nil {
			return v1.WorldOverview{}, ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			result.Coverage = v1.TileCoveragePartial
			result.MissingSpaces = append(result.MissingSpaces, id)
			continue
		}
		if err != nil {
			return v1.WorldOverview{}, err
		}
		if sample.LogicalEntities > math.MaxUint64-result.KnownCount {
			return v1.WorldOverview{}, v1.ErrUnavailable
		}
		result.KnownCount += sample.LogicalEntities
		var cells []v1.WorldCellPopulation
		var positionedTimers *uint64
		if len(sample.Cells) > 0 {
			cells = make([]v1.WorldCellPopulation, 0, len(sample.Cells))
			var total uint64
			for i := range sample.Cells {
				cell := &sample.Cells[i]
				cells = append(cells, v1.WorldCellPopulation{Cell: cell.Cell, SpatialCount: cell.Spatial, AuthorityCount: cell.Authority,
					PendingTimers: &cell.PendingTimers})
				total += cell.PendingTimers
			}
			positionedTimers = &total
		}
		result.Spaces = append(result.Spaces, v1.WorldSpaceSample{
			SpaceID: id, Bounds: sample.Bounds, TopologyVersion: sample.TopologyVersion, LogicalCount: sample.LogicalEntities,
			ScheduledMovers: sample.ScheduledMovers, PlannedMovers: sample.PlannedMovers, PendingCommands: &sample.PendingCommands, PositionedTimers: positionedTimers,
			OpenObservers: &sample.OpenObservers, SampledAt: sample.SampledAt, CellPopulations: cells,
		})
	}
	return result, nil
}
