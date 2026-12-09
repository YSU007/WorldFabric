package world

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"unicode/utf8"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/internal/runtimeevents"
)

var (
	ErrTopologyPlan     = errors.New("invalid topology plan")
	ErrTopologyConflict = errors.New("topology or change ID conflict")
)

// Topology is an independent view of committed geometry. ChangeID identifies
// the last change that altered geometry. The initial topology has version one.
type Topology struct {
	Version  uint64
	ChangeID string
	Bounds   foundation.Bounds
	Cells    []partition.Cell
}

// TopologyPlan requests a complete replacement of the Space layout.
type TopologyPlan struct {
	ID              string
	ExpectedVersion uint64
	Cells           []partition.Cell
}

type topologyRevision struct {
	version  uint64
	changeID string
	layout   *partition.Fixed
}

type topologyChange struct {
	expected uint64
	result   topologyRevision
}

func (r topologyRevision) snapshot(bounds foundation.Bounds) Topology {
	return Topology{Version: r.version, ChangeID: r.changeID, Bounds: bounds, Cells: r.layout.Cells()}
}

func (s *Space) Topology() Topology {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.topology.snapshot(s.config.Bounds)
}

// QueryIntersectingCells appends tiles with points inside the closed query,
// using one committed layout. Returned IDs are ordered by CellID.
func (s *Space) QueryIntersectingCells(dst []foundation.CellID, bounds foundation.Bounds) []foundation.CellID {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.topology.layout.Intersect(dst, bounds)
}

// QueryNeighbors appends edge-adjacent tiles from one committed layout.
func (s *Space) QueryNeighbors(dst []foundation.CellID, cell foundation.CellID) ([]foundation.CellID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	neighbors, found := s.topology.layout.Neighbors(dst, cell)
	if !found {
		return dst, ErrCell
	}
	return neighbors, nil
}

// ApplyTopology validates exact coverage and stages fresh Cell indexes. Readers
// and writers observe the complete old layout or the complete new layout. Chunk
// keys, entity state versions, and pending event IDs are unaffected. An entity
// receives a new authority epoch when its authoritative Cell ID changes.
//
// Retrying a ChangeID with the same expected version and layout returns its
// original result. Equivalent geometry is a no-op. The Space keeps change
// receipts for its lifetime.
func (s *Space) ApplyTopology(ctx context.Context, plan TopologyPlan) (Topology, error) {
	if err := ctx.Err(); err != nil {
		return Topology{}, err
	}
	if plan.ID == "" {
		return Topology{}, ErrTopologyPlan
	}
	layout, err := partition.NewFixed(s.config.Bounds, plan.Cells)
	if err != nil {
		return Topology{}, errors.Join(ErrTopologyPlan, err)
	}
	specs := layout.Cells()

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Topology{}, err
	}
	if prior, exists := s.topologyChanges[plan.ID]; exists {
		if prior.expected != plan.ExpectedVersion || !slices.Equal(prior.result.layout.Cells(), specs) {
			return Topology{}, fmt.Errorf("%w: change %q is already recorded", ErrTopologyConflict, plan.ID)
		}
		return prior.result.snapshot(s.config.Bounds), nil
	}
	if s.topology.version != plan.ExpectedVersion {
		return Topology{}, fmt.Errorf("%w: have version %d, expected %d", ErrTopologyConflict, s.topology.version, plan.ExpectedVersion)
	}
	if slices.Equal(s.topology.layout.Cells(), specs) {
		s.topologyChanges[plan.ID] = topologyChange{expected: plan.ExpectedVersion, result: s.topology}
		return s.topology.snapshot(s.config.Bounds), nil
	}
	if s.topology.version == math.MaxUint64 {
		return Topology{}, ErrExhausted
	}

	cells, single, err := buildCells(specs, s.config)
	if err != nil {
		return Topology{}, err
	}
	placements, err := s.stagePlacementsLocked(ctx, layout, cells)
	if err != nil {
		return Topology{}, err
	}

	// The world registry is always acquired after one Space lock. Registry
	// operations never acquire a Space lock.
	s.world.topologyMu.Lock()
	defer s.world.topologyMu.Unlock()
	if err := ctx.Err(); err != nil {
		return Topology{}, err
	}
	for id := range cells {
		if owner, claimed := s.world.cellOwners[id]; claimed && owner != s.ID() {
			return Topology{}, fmt.Errorf("%w: cell %q already belongs to space %q", ErrTopologyConflict, id, owner)
		}
	}
	for id := range s.cells {
		delete(s.world.cellOwners, id)
	}
	for id := range cells {
		s.world.cellOwners[id] = s.ID()
	}
	var geometry *runtimeevents.GeometryPublication
	if s.lifecycle != nil {
		geometry = &runtimeevents.GeometryPublication{PreviousVersion: s.topology.version, Local: true}
	}
	for _, placement := range placements {
		if geometry != nil {
			if placement.current.spatialCell.id != placement.next.spatialCell.id {
				geometry.SpatialChanges++
			}
			if placement.current.authority() != placement.next.authority() {
				geometry.AuthorityChanges++
			}
		}
		*placement.current = placement.next
	}
	s.cells, s.single = cells, single
	if s.ghostInterest != nil {
		s.pruneGhostLeasesLocked()
	}
	s.topology = topologyRevision{version: s.topology.version + 1, changeID: plan.ID, layout: layout}
	s.topologyChanges[plan.ID] = topologyChange{expected: plan.ExpectedVersion, result: s.topology}
	if geometry != nil {
		correlation := ""
		if len(plan.ID) <= 256 && utf8.ValidString(plan.ID) {
			correlation = strings.Clone(plan.ID)
		}
		s.publishLifecycleLocked(runtimeevents.Event{Type: runtimeevents.GeometryPublished, CorrelationID: correlation, Geometry: geometry})
	}
	return s.topology.snapshot(s.config.Bounds), nil
}

type stagedPlacement struct {
	current *placement
	next    placement
}

func (s *Space) stagePlacementsLocked(ctx context.Context, layout *partition.Fixed,
	cells map[foundation.CellID]*cell,
) ([]stagedPlacement, error) {
	prepared := make([]stagedPlacement, 0, len(s.entities))
	for id, current := range s.entities {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pos := current.record.Position()
		cellID, found := layout.Locate(pos)
		if !found {
			return nil, fmt.Errorf("%w: no placement for entity %d", ErrTopologyPlan, id)
		}
		authority, err := s.chooseAuthority(OwnershipRequest{
			Operation: OwnershipTopology, Entity: id, Current: current.authority(), Position: pos,
			SpatialCell: cellID, Layout: layout,
		})
		if err != nil {
			return nil, err
		}
		next := *current
		next.spatialCell, next.owner, next.epoch = cells[cellID], authority.Cell, authority.Epoch
		if prediction := current.prediction; prediction != nil && prediction.event != 0 {
			updated := *prediction
			updated.targets = forecastCells(layout, prediction.footprint)
			next.prediction = &updated
		}
		if err := next.spatialCell.real.Insert(id, pos); err != nil {
			return nil, err
		}
		next.spatialCell.spatialPopulation++
		next.spatialCell.pendingTimers += s.positionedTimers[id]
		cells[next.owner].authorityPopulation++
		next.haunts = s.hauntTargets(layout, &next)
		if err := updateHaunts(cells, &next, nil); err != nil {
			return nil, err
		}
		prepared = append(prepared, stagedPlacement{current: current, next: next})
	}
	return prepared, nil
}
