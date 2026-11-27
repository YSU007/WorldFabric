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
	"distributed_world_engine/engine/interest"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/spatial"
)

type Space struct {
	world  *World
	config SpaceConfig
	chunks chunks

	mu       sync.RWMutex
	index    spatial.Index
	entities map[foundation.EntityID]*entity.Record
	moving   map[foundation.EntityID]*entity.Record
	events   *simulation.Queue[entity.Command]
	now      foundation.SimTime
	tick     foundation.TickID
	running  atomic.Bool
}

func newSpace(w *World, c SpaceConfig) (*Space, error) {
	if c.ID == "" || c.Cell == "" || !c.Bounds.Valid() ||
		c.Bounds.Min.X == c.Bounds.Max.X || c.Bounds.Min.Y == c.Bounds.Max.Y ||
		c.TickInterval <= 0 {
		return nil, ErrConfig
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
	index, err := spatial.NewGrid(c.IndexSize)
	if err != nil {
		return nil, err
	}
	queue, err := simulation.NewQueue[entity.Command](c.EventLimit)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	return &Space{
		world: w, config: c, index: index, events: queue,
		chunks:   chunks{lo: chunkMin, hi: chunkMax, records: make(map[foundation.GridCoord]Chunk)},
		entities: make(map[foundation.EntityID]*entity.Record),
		moving:   make(map[foundation.EntityID]*entity.Record),
	}, nil
}

func (s *Space) ID() foundation.SpaceID  { return s.config.ID }
func (s *Space) Cell() foundation.CellID { return s.config.Cell }

func (s *Space) Spawn(ctx context.Context, spec entity.Spec) (foundation.EntityID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if !s.config.Bounds.Owns(spec.Position) {
		return 0, ErrOutOfWorld
	}
	id, err := s.world.allocateID()
	if err != nil {
		return 0, err
	}
	record, err := entity.NewRecord(id, spec)
	if err != nil {
		return 0, err
	}
	if err := s.index.Insert(id, spec.Position); err != nil {
		return 0, err
	}
	s.entities[id] = record
	if spec.Velocity != (foundation.Vec2{}) {
		s.moving[id] = record
	}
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
	record := s.entities[command.Target]
	if record == nil {
		return entity.ErrNotFound
	}

	switch command.Kind {
	case entity.Despawn:
		if err := s.index.Remove(command.Target); err != nil {
			return err
		}
		delete(s.entities, command.Target)
		delete(s.moving, command.Target)
		return nil
	case entity.Move:
		if !s.config.Bounds.Owns(command.Vector) {
			return ErrOutOfWorld
		}
		old := record.Position()
		if old == command.Vector {
			return nil
		}
		if err := s.index.Move(command.Target, command.Vector); err != nil {
			return err
		}
		if err := record.Apply(command); err != nil {
			return errors.Join(err, s.index.Move(command.Target, old))
		}
		return nil
	case entity.SetVelocity:
		if err := record.Apply(command); err != nil {
			return err
		}
		if command.Vector == (foundation.Vec2{}) {
			delete(s.moving, command.Target)
		} else {
			s.moving[command.Target] = record
		}
		return nil
	default:
		return record.Apply(command)
	}
}

// Snapshot is a trusted server read that includes private components.
func (s *Space) Snapshot(id foundation.EntityID) (entity.Snapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if record := s.entities[id]; record != nil {
		return record.Snapshot(), true
	}
	return entity.Snapshot{}, false
}

// Query returns copied public views, ordered by EntityID.
func (s *Space) Query(region interest.Region) ([]entity.View, error) {
	if !region.Valid() {
		return nil, interest.ErrRegion
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := s.index.Query(nil, region.Bounds())
	slices.Sort(ids)
	views := make([]entity.View, 0, len(ids))
	for _, id := range ids {
		record := s.entities[id]
		if region.Contains(record.Position()) {
			views = append(views, record.View())
		}
	}
	return views, nil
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
	for id, record := range s.moving {
		pos, velocity := record.Position(), record.Velocity()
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
