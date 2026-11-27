package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// ChunkReadProof belongs to the captured payload and grid of one Chunk.
type ChunkReadProof struct {
	store  *Store
	id     world.ChunkID
	layout [5 * 8]byte
	value  authoritykv.ReadProof
}

// Valid reports whether the result can be retained for an exact future read.
func (p ChunkReadProof) Valid() bool { return p.store != nil }

type ProvenChunk struct {
	Chunk     world.Chunk
	Proof     ChunkReadProof
	Found     bool
	Unchanged bool
}

// ReadChunkWithProof reads the grid and chunk at one store revision. If the
// previous proof still describes both rows, Unchanged is true and Chunk is
// empty. A store lacking proof reads returns an ordinary, uncacheable result.
func (s *Store) ReadChunkWithProof(ctx context.Context, config mesh.Config, id world.ChunkID, previous ChunkReadProof) (ProvenChunk, error) {
	reader, ok := s.kv.(authoritykv.ProvenReadStore)
	if !ok {
		chunk, found, err := s.ReadChunk(ctx, config, id)
		return ProvenChunk{Chunk: chunk, Found: found}, err
	}
	if err := s.validChunkID(config, id); err != nil {
		return ProvenChunk{}, err
	}
	layout := [5 * 8]byte(chunkLayoutData(config))
	if previous.store != s || previous.id != id || previous.layout != layout {
		previous = ChunkReadProof{}
	}
	layoutKey, chunkKey := s.chunkKeys(id)
	sample, err := reader.ReadProven(ctx, []string{layoutKey, chunkKey}, previous.value)
	if err != nil {
		return ProvenChunk{}, err
	}
	if sample.Unchanged {
		if !previous.Valid() {
			return ProvenChunk{}, errors.New("store confirmed an absent chunk read proof")
		}
		return ProvenChunk{Proof: previous, Found: true, Unchanged: true}, nil
	}
	var hasLayout bool
	var storedChunk authoritykv.Value
	for _, row := range sample.Values {
		switch row.Key {
		case layoutKey:
			if err := validateStoredChunkLayout(row, layout[:]); err != nil {
				return ProvenChunk{}, err
			}
			hasLayout = true
		case chunkKey:
			storedChunk = row
		}
	}
	if storedChunk.Key == "" {
		return ProvenChunk{}, nil
	}
	if !hasLayout {
		return ProvenChunk{}, errors.New("stored chunk has no grid metadata")
	}
	chunk, err := decodeStoredChunk(id, storedChunk)
	if err != nil {
		return ProvenChunk{}, err
	}
	return ProvenChunk{
		Chunk: chunk, Found: true,
		Proof: ChunkReadProof{store: s, id: id, layout: layout, value: sample.Proof},
	}, nil
}
