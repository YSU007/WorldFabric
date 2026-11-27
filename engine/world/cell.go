package world

import (
	"errors"
	"math"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/spatial"
)

var ErrCell = errors.New("cell not found in space")

type Authority struct {
	Cell  foundation.CellID
	Epoch foundation.Epoch
}

type cell struct {
	id     foundation.CellID
	bounds foundation.Bounds
	real   spatial.Index
	ghosts *ghost.Table
}

type placement struct {
	record *entity.Record
	cell   *cell
	epoch  foundation.Epoch
	haunts []foundation.CellID // sorted cell IDs carrying a replica
}

func (p *placement) authority() Authority {
	return Authority{Cell: p.cell.id, Epoch: p.epoch}
}

func (s *Space) Locate(pos foundation.Vec2) (foundation.CellID, error) {
	if s.single != nil && s.single.bounds.Owns(pos) {
		return s.single.id, nil
	}
	if id, found := s.topology.Locate(pos); found {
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
	from, to := p.cell, p.cell
	if !from.bounds.Owns(command.Vector) {
		id, err := s.Locate(command.Vector)
		if err != nil {
			return err
		}
		to = s.cells[id]
	}
	id := command.Target
	old := p.record.Position()
	if old == command.Vector {
		return nil
	}
	before := p.authority()
	if from == to {
		if err := from.real.Move(id, command.Vector); err != nil {
			return err
		}
		if err := p.record.Apply(command); err != nil {
			return errors.Join(err, from.real.Move(id, old))
		}
	} else {
		if p.epoch == math.MaxUint64 {
			return ErrExhausted
		}
		if err := to.real.Insert(id, command.Vector); err != nil {
			return err
		}
		if err := from.real.Remove(id); err != nil {
			return errors.Join(err, to.real.Remove(id))
		}
		if err := p.record.Apply(command); err != nil {
			return errors.Join(err, to.real.Remove(id), from.real.Insert(id, old))
		}
		p.cell = to
		p.epoch++
	}
	s.refreshHauntsLocked(id, p, before)
	return nil
}

func (s *Space) refreshHauntsLocked(id foundation.EntityID, p *placement, previous Authority) {
	if p.cell.ghosts == nil {
		return
	}
	pos, margin := p.record.Position(), s.config.GhostMargin
	b := s.config.Bounds
	targets := s.topology.Intersect(nil, foundation.Bounds{
		Min: foundation.Vec2{X: max(b.Min.X, pos.X-margin), Y: max(b.Min.Y, pos.Y-margin)},
		Max: foundation.Vec2{X: min(b.Max.X, pos.X+margin), Y: min(b.Max.Y, pos.Y+margin)},
	})
	i, found := slices.BinarySearch(targets, p.cell.id)
	if found {
		targets = slices.Delete(targets, i, i+1)
	}
	for _, old := range p.haunts {
		if _, keep := slices.BinarySearch(targets, old); !keep {
			s.removeGhost(id, old, previous)
		}
	}
	p.haunts = targets
	s.updateHauntsLocked(p)
}

func (s *Space) updateHauntsLocked(p *placement) {
	if len(p.haunts) == 0 {
		return
	}
	replica := ghost.Replica{Owner: p.cell.id, Epoch: p.epoch, View: p.record.View()}
	for _, target := range p.haunts {
		if _, err := s.cells[target].ghosts.Upsert(replica); err != nil {
			// Local projection only uses validated Reals and a Space-sized index.
			// An error here means the internal ownership/index invariant failed.
			panic(err)
		}
	}
}

func (s *Space) removeGhost(id foundation.EntityID, target foundation.CellID, source Authority) {
	if removed, err := s.cells[target].ghosts.Remove(id, source.Cell, source.Epoch); err != nil || !removed {
		panic("local ghost index diverged from haunt registration")
	}
}
