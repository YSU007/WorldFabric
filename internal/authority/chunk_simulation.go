package authority

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strconv"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/partition"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// ErrChunkSimulationUnassigned indicates that no single Cell contains
// the Chunk's entire intersection with the world.
var ErrChunkSimulationUnassigned = errors.New("chunk does not belong wholly to one cell")

type chunkSimulationSnapshot struct {
	state         mesh.ChunkSimulationState
	stateRevision int64
	gridRevision  int64
}

func (s *Store) chunkSimulationKey(id world.ChunkID) string {
	return s.prefix + "chunk-simulation/v1/" + strconv.FormatInt(id.X, 10) + "/" + strconv.FormatInt(id.Y, 10)
}

// ReadChunkSimulation captures state and authority in one linearizable read.
// Only the current member of the active owning Cell can obtain a binding.
func (s *Store) ReadChunkSimulation(ctx context.Context, config mesh.Config, actor mesh.Identity, id world.ChunkID) (mesh.ChunkSimulationState, error) {
	state, err := s.readChunkSimulation(ctx, config, actor, id)
	return state.state, err
}

// WriteChunkSimulation accepts only the caller's exact observed binding.
// A known comparison rejection permits revalidation of that same binding;
// an unknown result is returned without a second write.
func (s *Store) WriteChunkSimulation(ctx context.Context, config mesh.Config, actor mesh.Identity,
	request mesh.ChunkSimulationWriteRequest,
) (foundation.Version, error) {
	if len(request.Data) > world.MaxChunkBytes {
		return 0, world.ErrChunkSize
	}
	gridKey, _ := s.chunkKeys(request.ID)
	key := s.chunkSimulationKey(request.ID)
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		sample, err := s.readChunkSimulation(ctx, config, actor, request.ID)
		if err != nil {
			return 0, err
		}
		if sample.state.Binding != request.Binding {
			return 0, ErrFenced
		}
		if sample.state.Version != request.Expected {
			return sample.state.Version, world.ErrChunkVersion
		}
		if sample.state.Version == math.MaxUint64 {
			return sample.state.Version, world.ErrExhausted
		}
		next := sample.state.Version + 1
		body := make([]byte, 8, 8+len(request.Data))
		binary.BigEndian.PutUint64(body, uint64(next))
		body = append(body, request.Data...)
		checks := []authoritykv.Check{
			{Key: key, Revision: sample.stateRevision},
			{Key: gridKey, Revision: sample.gridRevision},
			{Key: s.topologyKey(), Revision: sample.state.Binding.TopologyRevision},
			{Key: s.memberKey(actor.Node), Revision: sample.state.Binding.MemberRevision},
		}
		writes := []authoritykv.Write{{Key: key, Data: body}}
		if sample.gridRevision == 0 {
			writes = append(writes, authoritykv.Write{Key: gridKey, Data: chunkLayoutData(config)})
		}
		// The Store boundary also compares the namespace placement mode.
		applied, err := s.transact(ctx, checks, writes)
		if err != nil {
			return 0, err
		}
		if applied {
			return next, nil
		}
	}
}

func (s *Store) readChunkSimulation(ctx context.Context, config mesh.Config, actor mesh.Identity, id world.ChunkID) (chunkSimulationSnapshot, error) {
	if err := s.validChunkID(config, id); err != nil {
		return chunkSimulationSnapshot{}, err
	}
	if !validIdentity(actor) {
		return chunkSimulationSnapshot{}, ErrNoMember
	}
	gridKey, _ := s.chunkKeys(id)
	stateKey := s.chunkSimulationKey(id)
	keys := []string{s.topologyKey(), s.memberKey(actor.Node), s.placementModeKey(), gridKey, stateKey}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return chunkSimulationSnapshot{}, err
	}
	if len(reads.values) != len(keys) {
		return chunkSimulationSnapshot{}, ErrPlacementSnapshot
	}
	mode := reads.values[s.placementModeKey()]
	if mode.Revision != s.placementWriteFence.Revision {
		return chunkSimulationSnapshot{}, ErrPlacementMode
	}
	live, err := s.readTopology(ctx, reads.get)
	if err != nil {
		return chunkSimulationSnapshot{}, err
	}
	if live.revision == 0 || live.Bounds != config.Bounds {
		return chunkSimulationSnapshot{}, ErrFenced
	}
	layout, err := live.Layout()
	if err != nil {
		return chunkSimulationSnapshot{}, err
	}
	cell, err := partition.ChunkOwner(layout, id.GridCoord, config.ChunkSize)
	if err != nil {
		return chunkSimulationSnapshot{}, ErrChunkSimulationUnassigned
	}
	member, memberCheck, err := s.readCurrentMember(ctx, reads.get, actor)
	if err != nil {
		return chunkSimulationSnapshot{}, err
	}
	if member.Cell != cell {
		return chunkSimulationSnapshot{}, ErrFenced
	}
	if _, active := live.authorityAssignment(actor.Node, cell); !active {
		return chunkSimulationSnapshot{}, ErrFenced
	}
	if live.frozen(cell) {
		return chunkSimulationSnapshot{}, ErrFrozen
	}

	state := mesh.ChunkSimulationState{ID: id, Binding: mesh.ChunkSimulationBinding{
		Cell: cell, Worker: actor, TopologyVersion: live.Version,
		TopologyRevision: live.revision, MemberRevision: memberCheck.Revision,
	}}
	grid, value := reads.values[gridKey], reads.values[stateKey]
	if grid.Key != "" {
		if grid.LeaseID != 0 {
			return chunkSimulationSnapshot{}, errors.New("stored chunk grid is leased")
		}
		if err := validateStoredChunkLayout(grid, chunkLayoutData(config)); err != nil {
			return chunkSimulationSnapshot{}, err
		}
	}
	if value.Key != "" {
		if grid.Key == "" || value.LeaseID != 0 {
			return chunkSimulationSnapshot{}, errors.New("stored chunk simulation state lacks a permanent grid or payload")
		}
		chunk, err := decodeStoredChunk(id, value)
		if err != nil {
			return chunkSimulationSnapshot{}, err
		}
		state.Version, state.Data = chunk.Version, chunk.Data
	}
	return chunkSimulationSnapshot{state: state, stateRevision: value.Revision, gridRevision: grid.Revision}, nil
}
