package world

import (
	"errors"
	"fmt"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/runtimeevents"
)

var ErrCell = errors.New("cell not found in space")

type Authority struct {
	Cell  foundation.CellID
	Epoch foundation.Epoch
}

type cell struct {
	id                                     foundation.CellID
	bounds                                 foundation.Bounds
	real                                   spatial.Index // canonical positions indexed in this Cell
	ghosts                                 *ghost.Table
	spatialPopulation, authorityPopulation uint64
	pendingTimers                          uint64
}

type placement struct {
	record         *entity.Record
	spatialCell    *cell
	spatialTile    spatial.TileAddress
	owner          foundation.CellID
	epoch          foundation.Epoch
	haunts         []foundation.CellID // sorted cell IDs carrying a replica
	explicitGhosts map[*ghostRegistration]struct{}
	prediction     *pathGhostInterest
}

func (p *placement) authority() Authority {
	return Authority{Cell: p.owner, Epoch: p.epoch}
}

func (s *Space) Locate(pos foundation.Vec2) (foundation.CellID, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.locateLocked(pos)
}

func (s *Space) locateLocked(pos foundation.Vec2) (foundation.CellID, error) {
	if s.single != nil && s.single.bounds.Owns(pos) {
		return s.single.id, nil
	}
	if id, found := s.topology.layout.Locate(pos); found {
		return id, nil
	}
	return "", ErrOutOfWorld
}

func (s *Space) Owner(id foundation.EntityID) (Authority, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if p := s.entities[id]; p != nil {
		return p.authority(), true
	}
	return Authority{}, false
}

func (s *Space) Ghost(cellID foundation.CellID, id foundation.EntityID) (ghost.Replica, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c := s.cells[cellID]
	if c == nil || c.ghosts == nil {
		return ghost.Replica{}, false
	}
	return c.ghosts.Get(id)
}

func (s *Space) moveLocked(p *placement, command entity.Command) error {
	from, to := p.spatialCell, p.spatialCell
	if !from.bounds.Owns(command.Vector) {
		id, err := s.locateLocked(command.Vector)
		if err != nil {
			return err
		}
		to = s.cells[id]
	}
	id := command.Target
	old := p.record.Position()
	if old == command.Vector {
		before := p.record.ViewVersion()
		if err := p.record.Apply(command); err != nil {
			return err
		}
		if p.record.ViewVersion() != before {
			s.updateHauntsLocked(p)
		}
		return nil
	}
	before := p.authority()
	next, err := s.chooseAuthority(OwnershipRequest{
		Operation: OwnershipMove, Entity: id, Current: before, Position: command.Vector,
		SpatialCell: to.id, Layout: s.topology.layout,
	})
	if err != nil {
		return err
	}
	if from == to {
		if err := from.real.Move(id, command.Vector); err != nil {
			return err
		}
		if err := p.record.Apply(command); err != nil {
			return errors.Join(err, from.real.Move(id, old))
		}
	} else {
		if err := to.real.Insert(id, command.Vector); err != nil {
			return err
		}
		if err := from.real.Remove(id); err != nil {
			return errors.Join(err, to.real.Remove(id))
		}
		if err := p.record.Apply(command); err != nil {
			return errors.Join(err, to.real.Remove(id), from.real.Insert(id, old))
		}
	}
	if from != to {
		from.spatialPopulation--
		to.spatialPopulation++
		timers := s.positionedTimers[id]
		from.pendingTimers -= timers
		to.pendingTimers += timers
	}
	s.updateAuthorityPopulation(before.Cell, next.Cell)
	p.spatialCell, p.owner, p.epoch = to, next.Cell, next.Epoch
	if s.tiles != nil {
		leaf := s.tiles.Leaf(p.record.Position())
		if leaf != p.spatialTile {
			start := s.beginTileMaintenance()
			s.tiles.Move(p.spatialTile, leaf)
			if index := s.tilesByKind[p.record.Kind()]; index != nil {
				index.Move(p.spatialTile, leaf)
			}
			if s.moverTiles != nil && s.moving[id] != nil {
				s.moverTiles.Move(p.spatialTile, leaf)
			}
			if s.plannedMoves[id] != 0 {
				s.planMoverTiles.Move(p.spatialTile, leaf)
			}
			s.recordTileMaintenanceLocked(start)
			p.spatialTile = leaf
		}
	}
	s.refreshHauntsLocked(id, p, before)
	if s.lifecycle != nil {
		if from != to {
			s.publishEntityLifecycleLocked(runtimeevents.SpatialChanged, id, p, from.id, 0)
		}
		if before != next {
			s.publishEntityLifecycleLocked(runtimeevents.LocalAuthorityChanged, id, p, before.Cell, before.Epoch)
		}
	}
	return nil
}

func (s *Space) refreshHauntsLocked(id foundation.EntityID, p *placement, previous Authority) {
	if p.spatialCell.ghosts == nil {
		return
	}
	targets := s.hauntTargets(s.topology.layout, p)
	prior := p.haunts
	for _, old := range prior {
		if _, keep := slices.BinarySearch(targets, old); !keep {
			s.removeGhost(id, old, previous)
		}
	}
	p.haunts = targets
	s.updateLiveHauntsLocked(p, prior)
}

func (s *Space) hauntTargets(layout *partition.Fixed, p *placement) []foundation.CellID {
	if p.spatialCell.ghosts == nil {
		return nil
	}
	pos, margin := p.record.Position(), s.config.GhostMargin
	var targets []foundation.CellID
	if margin > 0 {
		b := s.config.Bounds
		targets = layout.Intersect(nil, foundation.Bounds{
			Min: foundation.Vec2{X: max(b.Min.X, pos.X-margin), Y: max(b.Min.Y, pos.Y-margin)},
			Max: foundation.Vec2{X: min(b.Max.X, pos.X+margin), Y: min(b.Max.Y, pos.Y+margin)},
		})
	}
	if s.ghostInterest != nil {
		targets = s.ghostInterest.appendTargets(targets, layout, p)
	}
	if i, found := slices.BinarySearch(targets, p.owner); found {
		targets = slices.Delete(targets, i, i+1)
	}
	return targets
}

func (s *Space) updateHauntsLocked(p *placement) {
	s.updateLiveHauntsLocked(p, p.haunts)
}

func (s *Space) updateLiveHauntsLocked(p *placement, prior []foundation.CellID) {
	var installed func(ghost.Replica, foundation.CellID)
	if s.lifecycle != nil {
		installed = func(replica ghost.Replica, target foundation.CellID) {
			kind := runtimeevents.GhostUpdated
			if _, hadReplica := slices.BinarySearch(prior, target); !hadReplica {
				kind = runtimeevents.GhostCreated
			}
			s.publishLifecycleLocked(runtimeevents.Event{
				Type: kind, Entity: replica.View.ID, Cell: target, AuthorityCell: replica.Owner,
				Epoch: replica.Epoch, ViewVersion: replica.View.Version,
			})
		}
	}
	if err := updateHaunts(s.cells, p, installed); err != nil {
		// Live projections use validated Reals and indexes that support the full Space.
		// An error means the internal ownership/index invariant failed.
		panic(err)
	}
}

func updateHaunts(cells map[foundation.CellID]*cell, p *placement,
	installed func(ghost.Replica, foundation.CellID),
) error {
	if len(p.haunts) == 0 {
		return nil
	}
	replica := ghost.Replica{Owner: p.owner, Epoch: p.epoch, View: p.record.View()}
	for _, target := range p.haunts {
		applied, err := cells[target].ghosts.Upsert(replica)
		if err != nil {
			return err
		}
		if applied && installed != nil {
			installed(replica, target)
		}
	}
	return nil
}

func buildCells(specs []partition.Cell, config SpaceConfig) (map[foundation.CellID]*cell, *cell, error) {
	cells := make(map[foundation.CellID]*cell, len(specs))
	replicas := len(specs) > 1 && (config.GhostMargin > 0 || config.GhostInterestLimit > 0)
	var single *cell
	for _, spec := range specs {
		index, err := makeCellIndex(config, spec.ID, "Real")
		if err != nil {
			return nil, nil, err
		}
		worker := &cell{id: spec.ID, bounds: spec.Bounds, real: index}
		if len(specs) == 1 {
			single = worker
		} else if replicas {
			index, err := makeCellIndex(config, spec.ID, "Ghost")
			if err != nil {
				return nil, nil, err
			}
			worker.ghosts = ghost.New(index)
		}
		cells[spec.ID] = worker
	}
	return cells, single, nil
}

func makeCellIndex(config SpaceConfig, id foundation.CellID, role string) (spatial.Index, error) {
	index, err := config.IndexFactory(config.Bounds)
	if err != nil {
		return nil, fmt.Errorf("%w: cell %q %s index: %w", ErrConfig, id, role, err)
	}
	if index == nil {
		return nil, fmt.Errorf("%w: cell %q %s index factory returned nil", ErrConfig, id, role)
	}
	return index, nil
}

func (s *Space) removeGhost(id foundation.EntityID, target foundation.CellID, source Authority) {
	if removed, err := s.cells[target].ghosts.Remove(id, source.Cell, source.Epoch); err != nil || !removed {
		panic("local ghost index diverged from haunt registration")
	}
	if s.lifecycle != nil {
		s.publishLifecycleLocked(runtimeevents.Event{
			Type: runtimeevents.GhostRemoved, Entity: id, Cell: target, AuthorityCell: source.Cell, Epoch: source.Epoch,
		})
	}
}
