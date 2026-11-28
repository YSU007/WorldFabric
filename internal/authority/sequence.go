package authority

import (
	"context"
	"errors"
	"math"
	"strconv"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// RaiseEntityIDFloor reserves IDs through floor. An operator can use the
// greatest ID issued by the old timeline before opening a restored world.
func (s *Store) RaiseEntityIDFloor(ctx context.Context, floor foundation.EntityID) (foundation.EntityID, error) {
	if floor == math.MaxUint64 {
		return 0, entity.ErrExhausted
	}
	key := s.nextIDKey()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		current, revision, err := s.readEntitySequence(ctx)
		if err != nil {
			return 0, err
		}
		reserved := foundation.EntityID(current)
		var writes []authoritykv.Write
		if reserved < floor {
			reserved = floor
			writes = []authoritykv.Write{{Key: key, Data: strconv.AppendUint(nil, uint64(floor), 10)}}
		}
		// Even a satisfied floor must prove the sequence and storage mode
		// together. An empty success branch acknowledges without writing.
		applied, err := s.transact(ctx, []authoritykv.Check{{Key: key, Revision: revision}}, writes)
		if err != nil {
			return 0, err
		}
		if applied {
			return reserved, nil
		}
	}
}

func (s *Store) readEntitySequence(ctx context.Context) (uint64, int64, error) {
	return s.entitySequenceAt(ctx, s.kv.Get)
}

func (s *Store) entitySequenceAt(ctx context.Context, get readKey) (uint64, int64, error) {
	value, found, err := get(ctx, s.nextIDKey())
	if err != nil || !found {
		return 0, 0, err
	}
	sequence, err := strconv.ParseUint(string(value.Data), 10, 64)
	if err != nil || value.Revision <= 0 {
		return 0, 0, errors.New("invalid stored entity sequence")
	}
	return sequence, value.Revision, nil
}
