package mesh

import (
	"errors"
	"math"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
)

const maxChunkCacheBytes = 64 << 20

const (
	ChunkReadPath            = "/v1/chunk/read"
	ChunkWritePath           = "/v1/chunk/write"
	ChunkSimulationReadPath  = "/internal/v1/chunk/simulation/read"
	ChunkSimulationWritePath = "/internal/v1/chunk/simulation/write"
)

type ChunkReadRequest struct {
	ID world.ChunkID `json:"id"`
}

type ChunkReadResponse struct {
	ID      world.ChunkID      `json:"id"`
	Version foundation.Version `json:"version"`
	Data    []byte             `json:"data"`
}

type ChunkWriteRequest struct {
	ID       world.ChunkID      `json:"id"`
	Expected foundation.Version `json:"expected"`
	Data     []byte             `json:"data"`
}

type ChunkWriteResponse struct {
	Version foundation.Version `json:"version"`
}

type ChunkWriteConflict struct {
	Code    string             `json:"code"`
	Message string             `json:"message"`
	Version foundation.Version `json:"version"`
}

// ChunkSimulationBinding identifies the active Cell and Worker generation
// that produced a simulation state read. The binding is invalidated by a
// topology write (including admission changes) or member replacement.
type ChunkSimulationBinding struct {
	Cell             foundation.CellID `json:"cell"`
	Worker           Identity          `json:"worker"`
	TopologyVersion  uint64            `json:"topology_version"`
	TopologyRevision int64             `json:"topology_revision"`
	MemberRevision   int64             `json:"member_revision"`
}

// ChunkSimulationState reports the current binding even for an uninitialized
// simulation key, whose version is zero.
type ChunkSimulationState struct {
	ID      world.ChunkID          `json:"id"`
	Binding ChunkSimulationBinding `json:"binding"`
	Version foundation.Version     `json:"version"`
	Data    []byte                 `json:"data"`
}

type ChunkSimulationWriteRequest struct {
	ID       world.ChunkID          `json:"id"`
	Binding  ChunkSimulationBinding `json:"binding"`
	Expected foundation.Version     `json:"expected"`
	Data     []byte                 `json:"data"`
}

// ValidateChunkID scopes a coordinate to the configured World and Space. A
// chunk must contain at least one position in the half-open world bounds.
// Chunk identity does not depend on any Cell layout or assignment.
func (c Config) ValidateChunkID(id world.ChunkID) error {
	if c.World == "" || c.Space == "" || id.World != c.World || id.Space != c.Space ||
		!c.Bounds.Valid() || c.Bounds.Min.X >= c.Bounds.Max.X || c.Bounds.Min.Y >= c.Bounds.Max.Y {
		return world.ErrChunkScope
	}
	minimum, err := foundation.LocateGrid(c.Bounds.Min, c.ChunkSize)
	if err != nil {
		return errors.Join(world.ErrChunkScope, err)
	}
	last := foundation.Vec2{
		X: math.Nextafter(c.Bounds.Max.X, c.Bounds.Min.X),
		Y: math.Nextafter(c.Bounds.Max.Y, c.Bounds.Min.Y),
	}
	maximum, err := foundation.LocateGrid(last, c.ChunkSize)
	if err != nil {
		return errors.Join(world.ErrChunkScope, err)
	}
	if id.X < minimum.X || id.X > maximum.X || id.Y < minimum.Y || id.Y > maximum.Y {
		return world.ErrChunkScope
	}
	return nil
}
