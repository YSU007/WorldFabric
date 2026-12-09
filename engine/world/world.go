// Package world assembles the in-process world kernel.
package world

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/movement"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/simulation"
	"distributed_world_engine/engine/spatial"
	"distributed_world_engine/internal/runtimeevents"
)

var (
	ErrConfig     = errors.New("invalid world configuration")
	ErrOutOfWorld = errors.New("position outside space bounds")
	ErrExhausted  = errors.New("world sequence exhausted")
	ErrRunning    = errors.New("space tick runner already active")
	ErrAssignedID = errors.New("assigned ID must advance the world ID high water mark")
)

type Config struct {
	ID               foundation.WorldID
	Spaces           []SpaceConfig
	CaptureLifecycle bool
}

type SpaceConfig struct {
	ID          foundation.SpaceID
	Cell        foundation.CellID // Single-cell shorthand, mutually exclusive with Cells.
	Cells       []partition.Cell
	GhostMargin float64 // Zero disables boundary replicas.
	// GhostInterestLimit bounds the combined number of live region leases,
	// explicit leases, and predictions. A region may match many entities.
	// Zero disables those sources.
	GhostInterestLimit int
	Bounds             foundation.Bounds
	ChunkSize          float64
	IndexSize          float64
	TickInterval       time.Duration
	Mode               simulation.Mode // Omitted uses fixed ticks.
	EventLimit         int
	// SpatialTileDepth enables exact Space-relative tile counts. Zero disables aggregation.
	SpatialTileDepth uint8
	// SpatialTileKinds materializes exact counts for the listed immutable entity kinds.
	SpatialTileKinds []string
	// SpatialTileMovers indexes logical entities scheduled for fixed-tick velocity updates.
	SpatialTileMovers bool
	// SpatialTilePlanMovers indexes live targets of queued position commands in event-driven Spaces.
	SpatialTilePlanMovers bool
	// SpatialTileTiming measures the elapsed cost of actual tile index mutations.
	SpatialTileTiming bool
	// DebugObserverLimit enables a bounded registry of session-local diagnostic observers.
	DebugObserverLimit uint16
	// CaptureLifecycle enables events for this Space when it is hosted as a
	// partition of a larger Runtime. World creation is announced by Config.
	CaptureLifecycle bool
	// MotionConstraint is an optional pure, deterministic velocity policy.
	// It runs under the Space write lock and must not call back into Space.
	MotionConstraint movement.Constraint
	// OwnershipPolicy selects authoritative Cells. Nil follows spatial placement.
	OwnershipPolicy OwnershipPolicy `json:"-"`
	// IndexFactory creates a fresh, empty, independently mutable index for
	// each Real or Ghost table, including staged topology replacements. Both
	// tables can contain any point within the full Space bounds passed here.
	// The factory must not call back into Space. Nil uses Grid and IndexSize.
	IndexFactory func(bounds foundation.Bounds) (spatial.Index, error) `json:"-"`
}

type World struct {
	id     foundation.WorldID
	spaces map[foundation.SpaceID]*Space
	nextID atomic.Uint64

	topologyMu sync.Mutex
	cellOwners map[foundation.CellID]foundation.SpaceID
}

func New(config Config) (*World, error) {
	if config.ID == "" || len(config.Spaces) == 0 {
		return nil, ErrConfig
	}
	w := &World{
		id: config.ID, spaces: make(map[foundation.SpaceID]*Space, len(config.Spaces)),
		cellOwners: make(map[foundation.CellID]foundation.SpaceID),
	}
	for _, c := range config.Spaces {
		if w.spaces[c.ID] != nil {
			return nil, fmt.Errorf("%w: duplicate space %q", ErrConfig, c.ID)
		}
		s, err := newSpace(w, c)
		if err != nil {
			return nil, fmt.Errorf("space %q: %w", c.ID, err)
		}
		for id := range s.cells {
			if _, exists := w.cellOwners[id]; exists {
				return nil, fmt.Errorf("%w: duplicate cell %q", ErrConfig, id)
			}
			w.cellOwners[id] = s.ID()
		}
		if config.CaptureLifecycle || c.CaptureLifecycle {
			s.lifecycle, err = newSpaceLifecycle()
			if err != nil {
				return nil, err
			}
		}
		w.spaces[c.ID] = s
	}
	if config.CaptureLifecycle {
		for _, space := range w.spaces {
			space.publishSpaceLifecycle(runtimeevents.WorldCreated, "")
		}
	}
	return w, nil
}

func (w *World) ID() foundation.WorldID { return w.id }

func (w *World) Space(id foundation.SpaceID) (*Space, bool) {
	s, found := w.spaces[id]
	return s, found
}

func (w *World) allocateID() (foundation.EntityID, error) {
	for {
		last := w.nextID.Load()
		if last == math.MaxUint64 {
			return 0, ErrExhausted
		}
		if w.nextID.CompareAndSwap(last, last+1) {
			return foundation.EntityID(last + 1), nil
		}
	}
}

func (w *World) acceptAssignedID(id foundation.EntityID) error {
	for {
		last := w.nextID.Load()
		if uint64(id) <= last {
			return ErrAssignedID
		}
		if w.nextID.CompareAndSwap(last, uint64(id)) {
			return nil
		}
	}
}
