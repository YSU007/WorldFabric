package authority

import (
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// Leave headroom beyond the two prefix range operations and two control
// points. Oversized backend responses fall back to the guarded full scan.
const maxStickyMarkerPrefetch = 64

// loadStickyPrefetchedRows is reached only after the complete marker set and
// cluster identity were proved. Only rows still needed in that set can replace
// a canonical point read. Worker controls always come from the later read.
func (s *Store) loadStickyPrefetchedRows(result *WorkSnapshot, exact []int, proof authoritykv.PrefixChangesSnapshot,
	requested []string, next *workCache, markers map[foundation.EntityID]int64, actor mesh.Identity,
) ([]int, int, error) {
	prefetched := make(map[string]authoritykv.Value, len(requested))
	for _, key := range requested {
		prefetched[key] = authoritykv.Value{}
	}
	memberKey, topologyKey := s.memberKey(actor.Node), s.topologyKey()
	for _, row := range proof.Exact {
		if row.Key == memberKey || row.Key == topologyKey {
			continue
		}
		previous, wanted := prefetched[row.Key]
		if !wanted || previous.Revision != 0 || row.Revision <= 0 || row.Revision > proof.Revision {
			return nil, 0, ErrWorkIndexSchema
		}
		prefetched[row.Key] = row
	}
	remaining := exact[:0]
	for _, index := range exact {
		id := result.Indexed[index]
		row := prefetched[s.recordKey(id)]
		if row.Revision != 0 {
			record, err := decodeRecord(row)
			if err != nil {
				return nil, 0, err
			}
			if record.Authority.Entity != id {
				return nil, 0, ErrWorkIndexSchema
			}
			if !record.Deleted && identity(record.Authority) == actor && !inProgress(record.Migration) {
				result.Records[index] = s.admitWorkRecord(record, row, next, markers, actor.Node, true)
				continue
			}
		}
		remaining = append(remaining, index)
	}
	return remaining, len(exact) - len(remaining), nil
}
