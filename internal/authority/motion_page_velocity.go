package authority

import (
	"context"
	"errors"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// loadVelocityRead keeps the exact logical receipt/route semantics. In
// compact mode it also retains proof of the physical keys beneath the row
// so the eventual CAS needs no second lookup to materialize it.
func (s *Store) loadVelocityRead(ctx context.Context, reads *exactRead, actor mesh.Identity, id foundation.EntityID,
	keys []string,
) (*motionRecordValue, error) {
	if s.motionPages == nil || !validIdentity(actor) {
		return nil, reads.load(ctx, keys...)
	}
	snapshot, err := s.motionPages.readVelocitySnapshot(ctx, actor.Node, id, keys)
	if err != nil {
		return nil, err
	}
	values, err := snapshot.logicalValues()
	if err != nil {
		return nil, err
	}
	reads.values = make(map[string]authoritykv.Value, len(keys))
	for _, key := range keys {
		reads.values[key] = authoritykv.Value{}
	}
	for _, value := range values {
		reads.values[value.Key] = value
	}
	record, exists := snapshot.records[s.recordKey(id)]
	if !exists {
		return nil, nil
	}
	return &record, nil
}

// The actor name only selects which page to read; the physical base in the
// exact snapshot determines ownership. On a wrong guess discard the first
// receipt, member and topology readings along with the page. A second
// change in ownership falls back to the generic coherent lookup.
func (s *motionPageStore) readVelocitySnapshot(ctx context.Context, node foundation.NodeID, id foundation.EntityID,
	keys []string,
) (motionPageSnapshot, error) {
	addresses, _, err := s.recordAddresses(keys)
	if err != nil {
		return motionPageSnapshot{}, err
	}
	logical := s.recordPrefix + idPart(id)
	physical := s.physicalRecordKey(logical)
	for range 2 {
		pages := map[string]foundation.EntityID{s.pageKey(node, id): id}
		values, err := s.readPagesAndKeys(ctx, addresses, pages, s.raw.GetMany)
		if errors.Is(err, authoritykv.ErrReadLimit) {
			break
		}
		if err != nil {
			return motionPageSnapshot{}, err
		}
		base := authoritykv.Value{}
		for _, value := range values {
			if value.Key == physical {
				base = value
				break
			}
		}
		if base.Key == "" {
			return s.projectSnapshot(keys, addresses, nil, values)
		}
		record, err := s.readBase(logical, base)
		if err != nil {
			return motionPageSnapshot{}, err
		}
		if record.Authority.Node == node {
			return s.projectSnapshot(keys, addresses, pages, values)
		}
		node = record.Authority.Node
	}
	return s.readMany(ctx, keys, s.raw.GetMany)
}
