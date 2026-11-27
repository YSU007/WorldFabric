package world

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/ghost"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/spatial"
)

type Space struct {
	world  *World
	config SpaceConfig
	chunks chunks

	topology *partition.Fixed
	cells    map[foundation.CellID]*cell
	single   *cell
	mu       sync.RWMutex
	entities map[foundation.EntityID]*placement
	moving   map[foundation.EntityID]*placement
	events   *simulation.Queue[entity.Command]
	now      foundation.SimTime
	tick     foundation.TickID
	running  atomic.Bool
}

func newSpace(w *World, c SpaceConfig) (*Space, error) {
	if c.ID == "" || c.TickInterval <= 0 || c.GhostMargin < 0 || math.IsNaN(c.GhostMargin) ||
		math.IsInf(c.GhostMargin, 0) || (c.Cell != "" && len(c.Cells) != 0) {
		return nil, ErrConfig
	}
	layout := c.Cells
	if c.Cell != "" {
		layout = []partition.Cell{{ID: c.Cell, Bounds: c.Bounds}}
	}
	topology, err := partition.NewFixed(c.Bounds, layout)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	// Use the last representable point inside the half-open bounds.
	maxOwned := foundation.Vec2{
		X: math.Nextafter(c.Bounds.Max.X, c.Bounds.Min.X),
		Y: math.Nextafter(c.Bounds.Max.Y, c.Bounds.Min.Y),
	}
	chunkMin, err := foundation.LocateGrid(c.Bounds.Min, c.ChunkSize)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	chunkMax, err := foundation.LocateGrid(maxOwned, c.ChunkSize)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	for _, corner := range []foundation.Vec2{c.Bounds.Min, maxOwned} {
		if _, err := foundation.LocateGrid(corner, c.IndexSize); err != nil {
			return nil, errors.Join(ErrConfig, err)
		}
	}
	queue, err := simulation.NewQueue[entity.Command](c.EventLimit)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	c.Cells = nil
	s := &Space{
		world: w, config: c, topology: topology, events: queue,
		chunks:   chunks{lo: chunkMin, hi: chunkMax, records: make(map[foundation.GridCoord]Chunk)},
		cells:    make(map[foundation.CellID]*cell, len(layout)),
		entities: make(map[foundation.EntityID]*placement),
		moving:   make(map[foundation.EntityID]*placement),
	}
	for _, spec := range topology.Cells() {
		index, err := spatial.NewGrid(c.IndexSize)
		if err != nil {
			return nil, err
		}
		worker := &cell{id: spec.ID, bounds: spec.Bounds, real: index}
		if len(layout) > 1 && c.GhostMargin > 0 {
			index, err := spatial.NewGrid(c.IndexSize)
			if err != nil {
				return nil, err
			}
			worker.ghosts = ghost.New(index)
		}
		s.cells[spec.ID] = worker
		if len(layout) == 1 {
			s.single = worker
		}
	}
	return s, nil
}

func (s *Space) ID() foundation.SpaceID { return s.config.ID }

// Cell returns the sole cell ID when the Space has one cell.
func (s *Space) Cell() foundation.CellID {
	if s.single != nil {
		return s.single.id
	}
	return ""
}

func (s *Space) Spawn(ctx context.Context, spec entity.Spec) (foundation.EntityID, error) {
	return s.spawn(ctx, 0, spec)
}

// SpawnAssigned installs a fresh entity using a trusted directory's allocated
// ID. Assigned IDs arrive in strictly increasing order for this World.
func (s *Space) SpawnAssigned(ctx context.Context, id foundation.EntityID, spec entity.Spec) error {
	if id == 0 {
		return ErrAssignedID
	}
	_, err := s.spawn(ctx, id, spec)
	return err
}

func (s *Space) spawn(ctx context.Context, id foundation.EntityID, spec entity.Spec) (foundation.EntityID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	cellID, err := s.Locate(spec.Position)
	if err != nil {
		return 0, err
	}
	if id == 0 {
		id, err = s.world.allocateID()
	} else {
		err = s.world.acceptAssignedID(id)
	}
	if err != nil {
		return 0, err
	}
	record, err := entity.NewRecord(id, spec)
	if err != nil {
		return 0, err
	}
	p := &placement{record: record, cell: s.cells[cellID], epoch: 1}
	if err := p.cell.real.Insert(id, spec.Position); err != nil {
		return 0, err
	}
	s.entities[id] = p
	if spec.Velocity != (foundation.Vec2{}) {
		s.moving[id] = p
	}
	s.refreshHauntsLocked(id, p, p.authority())
	return id, nil
}

func (s *Space) Apply(ctx context.Context, command entity.Command) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.applyLocked(command)
}

func (s *Space) applyLocked(command entity.Command) error {
	if err := command.Validate(); err != nil {
		return err
	}
	p := s.entities[command.Target]
	if p == nil {
		return entity.ErrNotFound
	}

	switch command.Kind {
	case entity.Despawn:
		if err := p.cell.real.Remove(command.Target); err != nil {
			return err
		}
		for _, target := range p.haunts {
			s.removeGhost(command.Target, target, p.authority())
		}
		delete(s.entities, command.Target)
		delete(s.moving, command.Target)
		return nil
	case entity.Move:
		return s.moveLocked(p, command)
	case entity.SetVelocity:
		if err := p.record.Apply(command); err != nil {
			return err
		}
		if command.Vector == (foundation.Vec2{}) {
			delete(s.moving, command.Target)
		} else {
			s.moving[command.Target] = p
		}
		return nil
	default:
		before := p.record.ViewVersion()
		if err := p.record.Apply(command); err != nil {
			return err
		}
		if p.record.ViewVersion() != before {
			s.updateHauntsLocked(p)
		}
		return nil
	}
}

// Snapshot is a trusted server read that includes private components.
func (s *Space) Snapshot(id foundation.EntityID) (entity.Snapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if p := s.entities[id]; p != nil {
		return p.record.Snapshot(), true
	}
	return entity.Snapshot{}, false
}

func (s *Space) Time() (foundation.TickID, foundation.SimTime) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tick, s.now
}

func (s *Space) Schedule(ctx context.Context, at foundation.SimTime, command entity.Command) (simulation.EventID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	interval := foundation.SimTime(s.config.TickInterval)
	if at <= s.now || at > math.MaxInt64-math.MaxInt64%interval {
		return 0, simulation.ErrDeadline
	}
	if err := command.Validate(); err != nil {
		return 0, err
	}
	if s.entities[command.Target] == nil {
		return 0, entity.ErrNotFound
	}
	if command.Kind == entity.Move && !s.config.Bounds.Owns(command.Vector) {
		return 0, ErrOutOfWorld
	}
	if command.Kind == entity.SetComponent {
		command.Component.Data = bytes.Clone(command.Component.Data)
	}
	return s.events.Add(at, command)
}

func (s *Space) CancelEvent(id simulation.EventID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.events.Cancel(id)
}

type EventResult struct {
	ID     simulation.EventID
	At     foundation.SimTime
	Target foundation.EntityID
	Err    error
}

type MotionError struct {
	Target foundation.EntityID
	Err    error
}

type TickResult struct {
	Tick         foundation.TickID
	Time         foundation.SimTime
	Events       []EventResult
	MotionErrors []MotionError
}

// Step advances one fixed tick. Accepted ticks run to completion under a single
// writer lock. Per-command failures are reported in the result.
func (s *Space) Step(ctx context.Context) (TickResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return TickResult{}, err
	}
	interval := foundation.SimTime(s.config.TickInterval)
	if s.now > math.MaxInt64-interval {
		return TickResult{}, ErrExhausted
	}
	s.tick++
	s.now += interval
	result := TickResult{Tick: s.tick, Time: s.now}
	dt := s.config.TickInterval.Seconds()
	for id, p := range s.moving {
		pos, velocity := p.record.Position(), p.record.Velocity()
		next := foundation.Vec2{X: math.FMA(velocity.X, dt, pos.X), Y: math.FMA(velocity.Y, dt, pos.Y)}
		command := entity.Command{Target: id, Kind: entity.Move, Vector: next}
		if !s.config.Bounds.Owns(next) {
			command = entity.Command{Target: id, Kind: entity.SetVelocity}
		}
		if err := s.applyLocked(command); err != nil {
			result.MotionErrors = append(result.MotionErrors, MotionError{Target: id, Err: err})
		}
	}
	slices.SortFunc(result.MotionErrors, func(a, b MotionError) int {
		return cmp.Compare(a.Target, b.Target)
	})
	for {
		event, ok := s.events.PopDue(s.now)
		if !ok {
			break
		}
		err := s.applyLocked(event.Value)
		result.Events = append(result.Events, EventResult{ID: event.ID, At: event.At, Target: event.Value.Target, Err: err})
	}
	return result, nil
}

// Run paces fixed ticks against the wall clock until cancellation or a callback
// error. The callback runs outside the space lock. Use Step alone for replay.
func (s *Space) Run(ctx context.Context, afterStep func(TickResult) error) error {
	if !s.running.CompareAndSwap(false, true) {
		return ErrRunning
	}
	defer s.running.Store(false)
	ticker := time.NewTicker(s.config.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			result, err := s.Step(ctx)
			if err != nil {
				return err
			}
			if afterStep != nil {
				if err := afterStep(result); err != nil {
					return err
				}
			}
		}
	}
}
