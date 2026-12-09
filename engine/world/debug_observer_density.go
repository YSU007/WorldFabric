package world

import (
	"context"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/ctxlock"
)

const maxObserverLocationSamples = 128

type DebugObserverLocation = ObserverLocation

type ObserverLocation struct {
	Center    foundation.Vec2
	Enabled   bool
	SampledAt time.Time
}

// InspectLocation reads retained location metadata without cloning membership.
func (o *DebugObserver) InspectLocation(ctx context.Context) (DebugObserverLocation, error) {
	if err := ctxlock.RLock(ctx, &o.mu); err != nil {
		return DebugObserverLocation{}, err
	}
	defer o.mu.RUnlock()
	if o.cursor.closed == nil || o.cursor.closed.Load() {
		return DebugObserverLocation{}, ErrObserverClosed
	}
	return DebugObserverLocation{Center: o.state.Center, Enabled: o.state.Effective.Enabled, SampledAt: o.state.SampledAt}, nil
}

type ObserverCellDensity struct {
	Cell  foundation.CellID
	Count uint64
}

type DebugObserverDensity struct {
	TopologyVersion uint64
	Total           uint64
	Unassigned      uint64
	SampledAt       time.Time
	Oldest          time.Time
	Newest          time.Time
	Cells           []ObserverCellDensity
}

// LocateDebugObserverSamples groups retained observer centers by a single
// topology revision. The source samples themselves can have different times.
func (s *Space) LocateDebugObserverSamples(ctx context.Context, locations []DebugObserverLocation) (DebugObserverDensity, error) {
	if len(locations) > MaxDebugObservers {
		return DebugObserverDensity{}, spatial.ErrQueryBudget
	}
	return s.LocateObserverSamples(ctx, locations)
}

// LocateObserverSamples groups bounded centers in the current spatial topology.
// The caller supplies retained Runtime samples rather than visibility guesses.
func (s *Space) LocateObserverSamples(ctx context.Context, locations []ObserverLocation) (DebugObserverDensity, error) {
	if len(locations) > maxObserverLocationSamples {
		return DebugObserverDensity{}, spatial.ErrQueryBudget
	}
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return DebugObserverDensity{}, err
	}
	defer s.mu.RUnlock()
	if len(s.cells) > MaxPopulationCells {
		return DebugObserverDensity{}, spatial.ErrQueryBudget
	}
	cells := make([]foundation.CellID, 0, len(s.cells))
	for id := range s.cells {
		cells = append(cells, id)
	}
	return countObserverCenters(ctx, s.topology.version, cells, locations, func(position foundation.Vec2) (foundation.CellID, bool) {
		cell, err := s.locateLocked(position)
		return cell, err == nil
	})
}

// LocateObserverSamplesInLayout uses a single observed layout revision to
// classify retained centers. The layout is immutable for the duration.
func LocateObserverSamplesInLayout(ctx context.Context, version uint64, layout *partition.Fixed, locations []ObserverLocation) (DebugObserverDensity, error) {
	if version == 0 || layout == nil {
		return DebugObserverDensity{}, ErrObserverConfig
	}
	configured := layout.Cells()
	cells := make([]foundation.CellID, 0, len(configured))
	for _, cell := range configured {
		cells = append(cells, cell.ID)
	}
	return countObserverCenters(ctx, version, cells, locations, layout.Locate)
}

func countObserverCenters(ctx context.Context, version uint64, cells []foundation.CellID, locations []ObserverLocation,
	locate func(foundation.Vec2) (foundation.CellID, bool)) (DebugObserverDensity, error) {
	if len(cells) > MaxPopulationCells || len(locations) > maxObserverLocationSamples {
		return DebugObserverDensity{}, spatial.ErrQueryBudget
	}
	out := DebugObserverDensity{TopologyVersion: version, SampledAt: time.Now().UTC()}
	counts := make(map[foundation.CellID]uint64, len(locations))
	for _, location := range locations {
		if !location.Enabled {
			continue
		}
		if !location.Center.Valid() || location.SampledAt.IsZero() || location.SampledAt.After(out.SampledAt) {
			return DebugObserverDensity{}, ErrObserverConfig
		}
		out.Total++
		if out.Oldest.IsZero() || location.SampledAt.Before(out.Oldest) {
			out.Oldest = location.SampledAt
		}
		if location.SampledAt.After(out.Newest) {
			out.Newest = location.SampledAt
		}
		if cell, ok := locate(location.Center); ok {
			counts[cell]++
		} else {
			out.Unassigned++
		}
	}
	out.Cells = make([]ObserverCellDensity, 0, len(cells))
	for _, id := range cells {
		out.Cells = append(out.Cells, ObserverCellDensity{Cell: id, Count: counts[id]})
	}
	slices.SortFunc(out.Cells, func(a, b ObserverCellDensity) int { return strings.Compare(string(a.Cell), string(b.Cell)) })
	return out, ctx.Err()
}
