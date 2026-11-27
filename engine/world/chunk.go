package world

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sync"

	"distributed_world_engine/engine/foundation"
)

const MaxChunkBytes = 1 << 20

var (
	ErrChunkScope   = errors.New("chunk outside this world or space")
	ErrChunkVersion = errors.New("chunk version conflict")
	ErrChunkSize    = errors.New("chunk payload too large")
)

type ChunkID struct {
	World foundation.WorldID
	Space foundation.SpaceID
	foundation.GridCoord
}

// Chunk is an independent copy of versioned map data.
type Chunk struct {
	ID      ChunkID
	Version foundation.Version
	Data    []byte
}

type chunks struct {
	mu      sync.RWMutex
	lo, hi  foundation.GridCoord
	records map[foundation.GridCoord]Chunk
}

func (s *Space) ChunkAt(pos foundation.Vec2) (ChunkID, error) {
	if !s.config.Bounds.Owns(pos) {
		return ChunkID{}, ErrOutOfWorld
	}
	grid, err := foundation.LocateGrid(pos, s.config.ChunkSize)
	if err != nil {
		return ChunkID{}, err
	}
	return ChunkID{World: s.world.id, Space: s.config.ID, GridCoord: grid}, nil
}

func (s *Space) ReadChunk(id ChunkID) (Chunk, bool) {
	if !s.ownsChunk(id) {
		return Chunk{}, false
	}
	s.chunks.mu.RLock()
	defer s.chunks.mu.RUnlock()
	c, found := s.chunks.records[id.GridCoord]
	c.Data = bytes.Clone(c.Data)
	return c, found
}

// WriteChunk compares the current version and replaces the map payload. Use
// expected version zero to create a chunk.
func (s *Space) WriteChunk(ctx context.Context, id ChunkID, expected foundation.Version, data []byte) (foundation.Version, error) {
	if !s.ownsChunk(id) {
		return 0, ErrChunkScope
	}
	if len(data) > MaxChunkBytes {
		return 0, ErrChunkSize
	}
	s.chunks.mu.Lock()
	defer s.chunks.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	current := s.chunks.records[id.GridCoord]
	if current.Version != expected {
		return current.Version, ErrChunkVersion
	}
	if current.Version == math.MaxUint64 {
		return current.Version, ErrExhausted
	}
	next := current.Version + 1
	s.chunks.records[id.GridCoord] = Chunk{ID: id, Version: next, Data: bytes.Clone(data)}
	return next, nil
}

func (s *Space) ownsChunk(id ChunkID) bool {
	lo, hi := s.chunks.lo, s.chunks.hi
	return id.World == s.world.id && id.Space == s.config.ID &&
		id.X >= lo.X && id.X <= hi.X && id.Y >= lo.Y && id.Y <= hi.Y
}
