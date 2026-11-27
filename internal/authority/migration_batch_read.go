package authority

import (
	"context"

	"distributed_world_engine/engine/foundation"
)

// ReadHandoffBatch refreshes a bounded set of records in caller order. Its
// result can guide grouping. Write authorization requires a later CAS.
func (s *Store) ReadHandoffBatch(ctx context.Context, ids []foundation.EntityID) ([]Record, error) {
	if len(ids) == 0 || len(ids) > MaxHandoffBatch {
		return nil, ErrHandoffBatchLimit
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		if id == 0 {
			return nil, ErrNotFound
		}
		keys[i] = s.recordKey(id)
	}
	reads := exactRead{kv: s.kv}
	if err := reads.load(ctx, keys...); err != nil {
		return nil, err
	}
	records := make([]Record, len(ids))
	for i, id := range ids {
		r, err := s.recordAt(ctx, reads.get, id)
		if err != nil {
			return nil, err
		}
		records[i] = r
	}
	return records, nil
}
