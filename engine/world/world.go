// Package world assembles the in-process world kernel. Each space has one cell.
package world

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/foundation"
)

var (
	ErrConfig     = errors.New("invalid world configuration")
	ErrOutOfWorld = errors.New("position outside space bounds")
	ErrExhausted  = errors.New("world sequence exhausted")
	ErrRunning    = errors.New("space tick runner already active")
)

type Config struct {
	ID     foundation.WorldID
	Spaces []SpaceConfig
}

type SpaceConfig struct {
	ID           foundation.SpaceID
	Cell         foundation.CellID
	Bounds       foundation.Bounds
	ChunkSize    float64
	IndexSize    float64
	TickInterval time.Duration
	EventLimit   int
}

type World struct {
	id     foundation.WorldID
	spaces map[foundation.SpaceID]*Space
	nextID atomic.Uint64
}

func New(config Config) (*World, error) {
	if config.ID == "" || len(config.Spaces) == 0 {
		return nil, ErrConfig
	}
	w := &World{id: config.ID, spaces: make(map[foundation.SpaceID]*Space, len(config.Spaces))}
	cells := make(map[foundation.CellID]struct{}, len(config.Spaces))
	for _, c := range config.Spaces {
		if w.spaces[c.ID] != nil {
			return nil, fmt.Errorf("%w: duplicate space %q", ErrConfig, c.ID)
		}
		if _, exists := cells[c.Cell]; exists {
			return nil, fmt.Errorf("%w: duplicate cell %q", ErrConfig, c.Cell)
		}
		s, err := newSpace(w, c)
		if err != nil {
			return nil, fmt.Errorf("space %q: %w", c.ID, err)
		}
		w.spaces[c.ID] = s
		cells[c.Cell] = struct{}{}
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
