package debugobs

import (
	"context"
	"strconv"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	v1 "distributed_world_engine/management/v1"
)

func Compare(ctx context.Context, ids []uint64, inspect func(context.Context, uint64) (*v1.DebugObserver, error)) (*v1.DebugObserverComparison, error) {
	out := &v1.DebugObserverComparison{Consistency: v1.DebugObserverRetainedSamples,
		Rows: make([]v1.DebugObserverComparisonRow, len(ids)), SharedMembers: []string{}}
	counts := make(map[string]int)
	for index, id := range ids {
		sample, err := inspect(ctx, id)
		if err != nil {
			return nil, err
		}
		out.Rows[index].Observer = sample
		if index == 0 || sample.SampledAt.Before(out.OldestSampleAt) {
			out.OldestSampleAt = sample.SampledAt
		}
		if sample.SampledAt.After(out.NewestSampleAt) {
			out.NewestSampleAt = sample.SampledAt
		}
		for _, member := range sample.Membership {
			counts[member]++
		}
	}
	for index := range out.Rows {
		row := &out.Rows[index]
		row.Difference = []string{}
		for _, member := range row.Observer.Membership {
			if counts[member] != len(ids) {
				row.Difference = append(row.Difference, member)
			} else if index == 0 {
				out.SharedMembers = append(out.SharedMembers, member)
			}
		}
	}
	return out, ctx.Err()
}

func Projection(snapshot world.DebugObserverSnapshot, source string) *v1.DebugObserver {
	diagnostics := &v1.DebugObserverDiagnostics{
		SamplingDurationNs: snapshot.SamplingDuration.Nanoseconds(), MemberSource: source,
		MembershipReconciliationNs: snapshot.MembershipReconciliation.Nanoseconds(),
	}
	window := snapshot.MembershipWindow
	if !window.From.IsZero() {
		diagnostics.MembershipWindow = &v1.DebugMembershipWindow{From: window.From, To: window.To,
			Entered: window.Entered, Left: window.Left}
	}
	return &v1.DebugObserver{
		Diagnostics: diagnostics,
		ID:          snapshot.ID, Revision: snapshot.Revision, Target: snapshot.Anchor.Target,
		AnchorPosition: snapshot.Anchor.Position, Center: snapshot.Center, Defaults: observerConfiguration(snapshot.Defaults),
		Effective: observerConfiguration(snapshot.Effective), Overridden: snapshot.Overridden,
		Membership: DecimalIDs(snapshot.Membership), SampledAt: snapshot.SampledAt,
	}
}

func DecimalIDs[T ~uint64](ids []T) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = strconv.FormatUint(uint64(id), 10)
	}
	return out
}

func observerConfiguration(c world.ObserverConfiguration) v1.DebugObserverConfiguration {
	return v1.DebugObserverConfiguration{
		Shape: string(c.Shape), Radius: c.Radius, Width: c.Width, Height: c.Height,
		Hysteresis: c.Hysteresis, Offset: c.Offset, MaxEntities: c.MaxEntities, Enabled: c.Enabled, UpdateIntervalMS: int(c.UpdateInterval.Milliseconds()),
	}
}

func DensityGrid(sample world.DebugObserverDensity) v1.DebugObserverDensity {
	out := v1.DebugObserverDensity{TopologyVersion: sample.TopologyVersion, SampledAt: sample.SampledAt,
		OldestSampleAt: sample.Oldest, NewestSampleAt: sample.Newest, Total: sample.Total, Unassigned: sample.Unassigned,
		Cells: make([]v1.DebugObserverCellDensity, 0, len(sample.Cells))}
	for _, cell := range sample.Cells {
		out.Cells = append(out.Cells, v1.DebugObserverCellDensity{Cell: cell.Cell, Count: cell.Count})
	}
	return out
}

// RegionLocations selects retained centers by their Runtime positions.
// Only enabled centers contribute to the outside count.
func RegionLocations(locations []world.ObserverLocation, region *foundation.Bounds) ([]world.ObserverLocation, *v1.ObserverDensityRegion) {
	if region == nil {
		return locations, nil
	}
	selected := locations[:0]
	result := &v1.ObserverDensityRegion{Bounds: *region}
	for _, center := range locations {
		if !center.Enabled || region.Contains(center.Center) {
			selected = append(selected, center)
		} else {
			result.Outside++
		}
	}
	return selected, result
}

func PlayerDensityResult(scope v1.ControlScope, open uint64, sample world.DebugObserverDensity, region *v1.ObserverDensityRegion) (v1.PlayerObserverDensity, error) {
	total := sample.Total
	if region != nil {
		total += region.Outside
	}
	if total > open {
		return v1.PlayerObserverDensity{}, v1.ErrUnavailable
	}
	grid := DensityGrid(sample)
	grid.Region = region
	return v1.PlayerObserverDensity{ControlScope: scope, OpenSessions: open, Unobserved: open - total, Centers: grid}, nil
}
