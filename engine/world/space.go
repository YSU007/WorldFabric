package world

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/runtimeevents"
)

type Space struct {
	world          *World
	config         SpaceConfig
	chunks         chunks
	conditionScope [32]byte
	lifecycle      *spaceLifecycle
	tiles          *spatial.TileIndex
	tilesByKind    map[string]*spatial.TileIndex
	moverTiles     *spatial.TileIndex
	planMoverTiles *spatial.TileIndex

	mu               sync.RWMutex
	tileMaintenance  SpatialTileMaintenance
	topology         topologyRevision
	topologyChanges  map[string]topologyChange
	cells            map[foundation.CellID]*cell
	single           *cell
	entities         map[foundation.EntityID]*placement
	byKind           map[string]map[foundation.EntityID]struct{}
	moving           map[foundation.EntityID]*placement
	events           *simulation.Queue[scheduledCommand]
	timerGroups      map[foundation.EntityID]groupsByName
	positionedTimers map[foundation.EntityID]uint64
	plannedMoves     map[foundation.EntityID]uint64
	ghostInterest    *ghostInterest
	now              foundation.SimTime
	tick             foundation.TickID
	running          atomic.Bool
	openObservers    atomic.Int64
	nextObserver     atomic.Uint64

	debugMu        sync.Mutex
	debugObservers map[uint64]*DebugObserver
	debugMetrics   debugObserverCounters
}

func newSpace(w *World, c SpaceConfig) (*Space, error) {
	if c.Mode == "" {
		c.Mode = simulation.FixedTick
	}
	if c.ID == "" || c.DebugObserverLimit > MaxDebugObservers || !c.Mode.Valid() || c.TickInterval <= 0 || c.GhostInterestLimit < 0 || c.GhostMargin < 0 || math.IsNaN(c.GhostMargin) ||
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
	if c.IndexFactory == nil {
		for _, corner := range []foundation.Vec2{c.Bounds.Min, maxOwned} {
			if _, err := foundation.LocateGrid(corner, c.IndexSize); err != nil {
				return nil, errors.Join(ErrConfig, err)
			}
		}
		size := c.IndexSize
		c.IndexFactory = func(foundation.Bounds) (spatial.Index, error) { return spatial.NewGrid(size) }
	}
	tiles, err := spatial.NewTileIndex(c.Bounds, c.SpatialTileDepth)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	if c.SpatialTileTiming && tiles == nil {
		return nil, ErrConfig
	}
	var tilesByKind map[string]*spatial.TileIndex
	if len(c.SpatialTileKinds) > 0 {
		if tiles == nil || len(c.SpatialTileKinds) > spatial.MaxTileKinds {
			return nil, ErrConfig
		}
		c.SpatialTileKinds = slices.Clone(c.SpatialTileKinds)
		slices.Sort(c.SpatialTileKinds)
		tilesByKind = make(map[string]*spatial.TileIndex, len(c.SpatialTileKinds))
		for _, kind := range c.SpatialTileKinds {
			if !spatial.ValidTileKind(kind) || tilesByKind[kind] != nil {
				return nil, ErrConfig
			}
			tilesByKind[kind] = tiles.EmptyCounter()
		}
	}
	var moverTiles *spatial.TileIndex
	if c.SpatialTileMovers {
		if tiles == nil || c.Mode != simulation.FixedTick {
			return nil, ErrConfig
		}
		moverTiles = tiles.EmptyCounter()
	}
	var planMoverTiles *spatial.TileIndex
	if c.SpatialTilePlanMovers {
		if tiles == nil || c.Mode != simulation.EventDriven {
			return nil, ErrConfig
		}
		planMoverTiles = tiles.EmptyCounter()
	}
	queue, err := simulation.NewQueue[scheduledCommand](c.EventLimit)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	cells, single, err := buildCells(topology.Cells(), c)
	if err != nil {
		return nil, err
	}
	ghostInterest, err := newGhostInterest(c.GhostInterestLimit)
	if err != nil {
		return nil, errors.Join(ErrConfig, err)
	}
	c.Cells = nil
	var scope [32]byte
	if _, err := rand.Read(scope[:]); err != nil {
		return nil, err
	}
	return &Space{
		world: w, config: c, events: queue, conditionScope: scope, tiles: tiles, tilesByKind: tilesByKind, moverTiles: moverTiles,
		planMoverTiles:  planMoverTiles,
		topology:        topologyRevision{version: 1, layout: topology},
		topologyChanges: make(map[string]topologyChange),
		chunks:          chunks{lo: chunkMin, hi: chunkMax, records: make(map[foundation.GridCoord]Chunk)},
		cells:           cells, single: single,
		entities:    make(map[foundation.EntityID]*placement),
		byKind:      make(map[string]map[foundation.EntityID]struct{}),
		moving:      make(map[foundation.EntityID]*placement),
		timerGroups: make(map[foundation.EntityID]groupsByName), ghostInterest: ghostInterest,
	}, nil
}

func (s *Space) ID() foundation.SpaceID { return s.config.ID }

// Cell returns the sole cell ID when the Space has one cell.
func (s *Space) Cell() foundation.CellID {
	s.mu.RLock()
	defer s.mu.RUnlock()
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
	cellID, err := s.locateLocked(spec.Position)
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
	authority, err := s.chooseAuthority(OwnershipRequest{
		Operation: OwnershipSpawn, Entity: id, Position: spec.Position, SpatialCell: cellID, Layout: s.topology.layout,
	})
	if err != nil {
		return 0, err
	}
	p := &placement{record: record, spatialCell: s.cells[cellID], owner: authority.Cell, epoch: authority.Epoch}
	if err := p.spatialCell.real.Insert(id, spec.Position); err != nil {
		return 0, err
	}
	s.entities[id] = p
	p.spatialCell.spatialPopulation++
	s.cells[p.owner].authorityPopulation++
	if s.tiles != nil {
		p.spatialTile = s.tiles.Leaf(spec.Position)
		start := s.beginTileMaintenance()
		s.tiles.Add(p.spatialTile)
		if index := s.tilesByKind[spec.Kind]; index != nil {
			index.Add(p.spatialTile)
		}
		s.recordTileMaintenanceLocked(start)
	}
	if s.byKind[spec.Kind] == nil {
		s.byKind[spec.Kind] = make(map[foundation.EntityID]struct{})
	}
	s.byKind[spec.Kind][id] = struct{}{}
	if spec.Velocity != (foundation.Vec2{}) {
		s.setMoverLocked(id, p, true)
	}
	s.refreshHauntsLocked(id, p, p.authority())
	if s.lifecycle != nil {
		s.publishEntityLifecycleLocked(runtimeevents.EntityCreated, id, p, "", 0)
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
	p := s.entities[command.Target]
	if p == nil {
		return entity.ErrNotFound
	}
	if err := p.record.CheckVersion(command); err != nil {
		return err
	}
	beforeVersion := p.record.Version()
	if command.Moves() {
		err := s.moveLocked(p, command)
		if err == nil && s.lifecycle != nil && p.record.Version() != beforeVersion {
			s.publishEntityLifecycleLocked(runtimeevents.EntityChanged, command.Target, p, "", 0)
		}
		return err
	}

	switch command.Kind {
	case entity.Despawn:
		if err := p.spatialCell.real.Remove(command.Target); err != nil {
			return err
		}
		for _, target := range p.haunts {
			s.removeGhost(command.Target, target, p.authority())
		}
		if s.ghostInterest != nil {
			s.ghostInterest.retire(p)
		}
		p.spatialCell.pendingTimers -= s.positionedTimers[command.Target]
		delete(s.positionedTimers, command.Target)
		delete(s.entities, command.Target)
		p.spatialCell.spatialPopulation--
		s.cells[p.owner].authorityPopulation--
		kind := p.record.Kind()
		if s.tiles != nil {
			start := s.beginTileMaintenance()
			s.tiles.Remove(p.spatialTile)
			if s.plannedMoves[command.Target] != 0 {
				s.planMoverTiles.Remove(p.spatialTile)
				delete(s.plannedMoves, command.Target)
			}
			if index := s.tilesByKind[kind]; index != nil {
				index.Remove(p.spatialTile)
			}
			s.recordTileMaintenanceLocked(start)
		}
		delete(s.byKind[kind], command.Target)
		if len(s.byKind[kind]) == 0 {
			delete(s.byKind, kind)
		}
		s.setMoverLocked(command.Target, p, false)
		s.cancelEntityPlansLocked(command.Target)
		if s.lifecycle != nil {
			s.publishEntityLifecycleLocked(runtimeevents.EntityDeleted, command.Target, p, "", 0)
		}
		return nil
	case entity.SetVelocity:
		if err := p.record.Apply(command); err != nil {
			return err
		}
		s.setMoverLocked(command.Target, p, command.Vector != (foundation.Vec2{}))
		if s.lifecycle != nil && p.record.Version() != beforeVersion {
			s.publishEntityLifecycleLocked(runtimeevents.EntityChanged, command.Target, p, "", 0)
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
		if s.lifecycle != nil && p.record.Version() != beforeVersion {
			s.publishEntityLifecycleLocked(runtimeevents.EntityChanged, command.Target, p, "", 0)
		}
		return nil
	}
}

func (s *Space) setMoverLocked(id foundation.EntityID, p *placement, moving bool) {
	if (s.moving[id] != nil) == moving {
		return
	}
	if moving {
		s.moving[id] = p
		if s.moverTiles != nil {
			start := s.beginTileMaintenance()
			s.moverTiles.Add(p.spatialTile)
			s.recordTileMaintenanceLocked(start)
		}
	} else {
		delete(s.moving, id)
		if s.moverTiles != nil {
			start := s.beginTileMaintenance()
			s.moverTiles.Remove(p.spatialTile)
			s.recordTileMaintenanceLocked(start)
		}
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

// Step advances one logical boundary. Event-driven Spaces are idle when no
// timer is pending. Hybrid Spaces walk periodic boundaries and exact deadlines.
func (s *Space) Step(ctx context.Context) (TickResult, error) {
	result, _, err := s.stepThrough(ctx, math.MaxInt64)
	return result, err
}

func (s *Space) stepThrough(ctx context.Context, limit foundation.SimTime) (TickResult, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return TickResult{}, false, err
	}
	at, exists, err := s.nextBoundaryLocked()
	if err != nil {
		return TickResult{}, false, err
	}
	if !exists || at > limit {
		return TickResult{Tick: s.tick, Time: s.now}, false, nil
	}
	return s.advanceLocked(at), true, nil
}

func (s *Space) nextBoundaryLocked() (foundation.SimTime, bool, error) {
	event, pending := s.events.Next()
	if s.ghostInterest != nil && s.config.Mode == simulation.EventDriven {
		if expiry, exists := s.ghostInterest.expiry.Next(); exists && (!pending || expiry < event) {
			event, pending = expiry, true
		}
	}
	if pending {
		// A plan may have reached this Space after its event deadline.
		event = max(event, s.now)
	}
	if s.config.Mode == simulation.EventDriven {
		return event, pending, nil
	}
	interval := foundation.SimTime(s.config.TickInterval)
	period := s.now - s.now%interval
	if period > math.MaxInt64-interval {
		if s.config.Mode == simulation.Hybrid && pending {
			return event, true, nil
		}
		return 0, false, ErrExhausted
	}
	fixed := period + interval
	if s.config.Mode == simulation.Hybrid && pending && event < fixed {
		return event, true, nil
	}
	return fixed, true, nil
}

func (s *Space) advanceLocked(at foundation.SimTime) TickResult {
	dt := time.Duration(at - s.now).Seconds()
	s.tick++
	s.now = at
	if s.ghostInterest != nil {
		s.expireGhostPredictionsLocked()
	}
	result := TickResult{Tick: s.tick, Time: s.now}
	if s.config.Mode != simulation.EventDriven {
		for id, p := range s.moving {
			pos, velocity := p.record.Position(), p.record.Velocity()
			command := movement.VelocityCommand(id, pos, velocity, dt, s.config.Bounds, s.config.MotionConstraint)
			if err := s.applyLocked(command); err != nil {
				result.MotionErrors = append(result.MotionErrors, MotionError{Target: id, Err: err})
			}
		}
		slices.SortFunc(result.MotionErrors, func(a, b MotionError) int {
			return cmp.Compare(a.Target, b.Target)
		})
	}
	for {
		event, ok := s.events.PopDue(s.now)
		if !ok {
			break
		}
		s.forgetGroupEventLocked(event)
		command := event.Value.command
		s.removePositionedTimerLocked(command.Target)
		s.removePlannedMoveLocked(command)
		err := s.applyLocked(command)
		if s.lifecycle != nil {
			if err == nil {
				s.publishTimerLifecycleLocked(runtimeevents.TimerFired, event, "applied", "")
			} else {
				s.publishTimerLifecycleLocked(runtimeevents.TimerFailed, event, "rejected", "")
			}
		}
		result.Events = append(result.Events, EventResult{ID: event.ID, At: event.At, Target: command.Target, Err: err})
	}
	return result
}

// Run paces simulation against the wall clock until cancellation or a
// callback error. The callback runs outside the Space lock. Event and hybrid
// modes use TickInterval as the poll cadence and preserve exact logical
// deadlines. Step alone can jump directly to the next boundary for replay.
func (s *Space) Run(ctx context.Context, afterStep func(TickResult) error) (terminal error) {
	if !s.running.CompareAndSwap(false, true) {
		return ErrRunning
	}
	defer s.running.Store(false)
	if s.lifecycle != nil {
		s.publishSpaceLifecycle(runtimeevents.SpaceStarted, "")
		defer func() {
			reason := ""
			if ctx.Err() != nil {
				reason = "shutdown"
			} else if terminal != nil {
				reason = "runtime_error"
			}
			s.publishSpaceLifecycle(runtimeevents.SpaceStopped, reason)
		}()
	}
	ticker := time.NewTicker(s.config.TickInterval)
	defer ticker.Stop()
	wallStart := time.Now()
	_, logicalStart := s.Time()
	fixed := s.config.Mode == simulation.FixedTick
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			elapsed := foundation.SimTime(time.Since(wallStart))
			limit := logicalStart + min(elapsed, math.MaxInt64-logicalStart)
			if fixed {
				limit = math.MaxInt64
			}
			for {
				result, advanced, err := s.stepThrough(ctx, limit)
				if err != nil {
					return err
				}
				if !advanced {
					break
				}
				if afterStep != nil {
					if err := afterStep(result); err != nil {
						return err
					}
				}
				if fixed {
					break
				}
			}
		}
	}
}
