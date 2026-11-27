package authority

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strconv"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/engine/world"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// ReadChunk loads map data independently of the topology and entity directory.
func (s *Store) ReadChunk(ctx context.Context, config mesh.Config, id world.ChunkID) (world.Chunk, bool, error) {
	if err := s.validChunkID(config, id); err != nil {
		return world.Chunk{}, false, err
	}
	layoutKey, key := s.chunkKeys(id)
	chunk, revision, _, err := s.inspectChunk(ctx, id, key, layoutKey, chunkLayoutData(config))
	return chunk, revision != 0, err
}

// WriteChunk creates or replaces the payload at expected. Expected zero means
// the key is absent. Concurrent or repeated writes with a stale expected
// version return the current version and world.ErrChunkVersion.
//
// ErrResultUnknown from the authority backend is propagated without replay.
// Read the chunk to reconcile the current version before a further update.
func (s *Store) WriteChunk(ctx context.Context, config mesh.Config, id world.ChunkID, expected foundation.Version, data []byte) (foundation.Version, error) {
	if err := s.validChunkID(config, id); err != nil {
		return 0, err
	}
	if len(data) > world.MaxChunkBytes {
		return 0, world.ErrChunkSize
	}
	layoutKey, key := s.chunkKeys(id)
	layout := chunkLayoutData(config)
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		current, revision, layoutRevision, err := s.inspectChunk(ctx, id, key, layoutKey, layout)
		if err != nil {
			return 0, err
		}
		if current.Version != expected {
			return current.Version, world.ErrChunkVersion
		}
		if current.Version == math.MaxUint64 {
			return current.Version, world.ErrExhausted
		}

		next := current.Version + 1
		// Keep bytes binary inside the KV; the etcd Gateway applies one
		// base64 layer to the entire record.
		payload := make([]byte, 8, 8+len(data))
		binary.BigEndian.PutUint64(payload, uint64(next))
		payload = append(payload, data...)
		checks := []authoritykv.Check{
			{Key: key, Revision: revision},
			{Key: layoutKey, Revision: layoutRevision},
		}
		writes := []authoritykv.Write{{Key: key, Data: payload}}
		if layoutRevision == 0 {
			writes = append(writes, authoritykv.Write{Key: layoutKey, Data: layout})
		}
		applied, err := s.kv.Transact(ctx, checks, writes)
		if err != nil {
			return 0, err
		}
		if applied {
			return next, nil
		}
		// Only a known failed compare can retry. The next read reports a
		// stale payload version or accepts the concurrently established grid.
	}
}

func (s *Store) validChunkID(config mesh.Config, id world.ChunkID) error {
	if !validName(string(id.World)) || !validName(string(id.Space)) ||
		s.prefix != "authority/"+part(Namespace(config.World, config.Space))+"/" {
		return world.ErrChunkScope
	}
	return config.ValidateChunkID(id)
}

func (s *Store) chunkKeys(id world.ChunkID) (layout, payload string) {
	base := s.prefix + "chunks/"
	return base + "grid", base + strconv.FormatInt(id.X, 10) + "/" + strconv.FormatInt(id.Y, 10)
}

func chunkLayoutData(config mesh.Config) []byte {
	data := make([]byte, 0, 5*8)
	for _, value := range []float64{
		config.ChunkSize, config.Bounds.Min.X, config.Bounds.Min.Y, config.Bounds.Max.X, config.Bounds.Max.Y,
	} {
		// Canonicalize both signed zeros to the same physical grid.
		if value == 0 {
			value = 0
		}
		data = binary.BigEndian.AppendUint64(data, math.Float64bits(value))
	}
	return data
}

func (s *Store) chunkLayoutRevision(ctx context.Context, key string, layout []byte) (int64, error) {
	value, found, err := s.kv.Get(ctx, key)
	if err != nil || !found {
		return 0, err
	}
	if err := validateStoredChunkLayout(value, layout); err != nil {
		return 0, err
	}
	return value.Revision, nil
}

func validateStoredChunkLayout(value authoritykv.Value, layout []byte) error {
	if len(value.Data) != len(layout) || value.Revision <= 0 {
		return errors.New("invalid stored chunk grid")
	}
	if !bytes.Equal(value.Data, layout) {
		return world.ErrChunkScope
	}
	return nil
}

// inspectChunk allows the first writer to initialize a grid concurrently with
// a read. A chunk and its initial grid metadata are created in the same CAS.
func (s *Store) inspectChunk(ctx context.Context, id world.ChunkID, key, layoutKey string, layout []byte) (world.Chunk, int64, int64, error) {
	layoutRevision, err := s.chunkLayoutRevision(ctx, layoutKey, layout)
	if err != nil {
		return world.Chunk{}, 0, 0, err
	}
	value, found, err := s.kv.Get(ctx, key)
	if err != nil || !found {
		return world.Chunk{}, 0, layoutRevision, err
	}
	if layoutRevision == 0 {
		layoutRevision, err = s.chunkLayoutRevision(ctx, layoutKey, layout)
		if err != nil {
			return world.Chunk{}, 0, 0, err
		}
		if layoutRevision == 0 {
			return world.Chunk{}, 0, 0, errors.New("stored chunk has no grid metadata")
		}
	}
	chunk, err := decodeStoredChunk(id, value)
	if err != nil {
		return world.Chunk{}, 0, 0, err
	}
	return chunk, value.Revision, layoutRevision, nil
}

func decodeStoredChunk(id world.ChunkID, value authoritykv.Value) (world.Chunk, error) {
	if len(value.Data) < 8 || len(value.Data) > world.MaxChunkBytes+8 || value.Revision <= 0 {
		return world.Chunk{}, errors.New("invalid stored chunk")
	}
	version := foundation.Version(binary.BigEndian.Uint64(value.Data))
	if version == 0 {
		return world.Chunk{}, errors.New("invalid stored chunk version")
	}
	chunk := world.Chunk{ID: id, Version: version}
	if len(value.Data) > 8 {
		chunk.Data = value.Data[8:]
	}
	return chunk, nil
}
