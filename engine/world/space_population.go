package world

import (
	"context"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/internal/ctxlock"
)

// SpacePopulation describes one local sample of the authoritative Space.
type SpacePopulation struct {
	Bounds          foundation.Bounds
	TopologyVersion uint64
	LogicalEntities uint64
	ScheduledMovers *uint64
	PlannedMovers   *uint64
	PendingCommands uint64
	OpenObservers   uint64
	SampledAt       time.Time
	Cells           []CellPopulation
}

type CellPopulation struct {
	Cell               foundation.CellID
	Spatial, Authority uint64
	PendingTimers      uint64
}

const MaxPopulationCells = 64

func (s *Space) updateAuthorityPopulation(before, after foundation.CellID) {
	if before != after {
		s.cells[before].authorityPopulation--
		s.cells[after].authorityPopulation++
	}
}

// addPositionedTimersLocked counts queued commands by the target's current
// spatial Cell. Only targets with a live placement occupy a map entry.
func (s *Space) addPositionedTimersLocked(target foundation.EntityID, count uint64) {
	p := s.entities[target]
	if p == nil {
		return
	}
	if s.positionedTimers == nil {
		s.positionedTimers = make(map[foundation.EntityID]uint64)
	}
	s.positionedTimers[target] += count
	p.spatialCell.pendingTimers += count
}

func (s *Space) removePositionedTimerLocked(target foundation.EntityID) {
	p := s.entities[target]
	if p == nil {
		return // An ungrouped command can remain queued after its target is removed.
	}
	count := s.positionedTimers[target]
	if count == 1 {
		delete(s.positionedTimers, target)
	} else {
		s.positionedTimers[target] = count - 1
	}
	p.spatialCell.pendingTimers--
}

// InspectPopulation samples the Space totals and its bounded Cell roster without scanning entities or tiles.
func (s *Space) InspectPopulation(ctx context.Context) (SpacePopulation, error) {
	if err := ctxlock.RLock(ctx, &s.mu); err != nil {
		return SpacePopulation{}, err
	}
	defer s.mu.RUnlock()
	out := SpacePopulation{
		Bounds: s.config.Bounds, TopologyVersion: s.topology.version, LogicalEntities: uint64(len(s.entities)),
		PendingCommands: uint64(s.events.Len()), OpenObservers: uint64(max(0, s.openObservers.Load())),
		SampledAt: time.Now().UTC(),
	}
	if s.config.Mode == simulation.FixedTick {
		moving := uint64(len(s.moving))
		out.ScheduledMovers = &moving
	} else if s.planMoverTiles != nil {
		moving := uint64(len(s.plannedMoves))
		out.PlannedMovers = &moving
	}
	if len(s.cells) <= MaxPopulationCells {
		cells := make([]CellPopulation, 0, len(s.cells))
		for id, cell := range s.cells {
			if id == "" || len(id) > 128 || !utf8.ValidString(string(id)) {
				return out, ctx.Err() // The complete distribution cannot fit the Management response budget.
			}
			cells = append(cells, CellPopulation{id, cell.spatialPopulation, cell.authorityPopulation, cell.pendingTimers})
		}
		slices.SortFunc(cells, func(a, b CellPopulation) int { return strings.Compare(string(a.Cell), string(b.Cell)) })
		out.Cells = cells
	}
	return out, ctx.Err()
}
