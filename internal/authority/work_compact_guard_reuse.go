package authority

import (
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// The byte cap still applies. This row bound lets a Worker retain complete
// guarded cohorts when its small moving records exceed 1,024 rows.
const maxCompactGuardBases = 2048

// compactGuardBases retains immutable physical bases alongside the guard
// revision read in the same transaction. It never retains page contents.
type compactGuardBases struct {
	actor mesh.Identity
	rows  map[foundation.EntityID]compactGuardBase
	bytes int
}

type compactGuardBase struct {
	record  Record
	guard   int64
	size    int
	rebased bool
	stopped bool // One sample from a confirmed guarded Stop, never a generic stationary row.
}

func (c *compactGuardBases) remember(base Record, size int, guard int64) {
	c.rememberEntry(compactGuardBase{record: base, guard: guard, size: size})
}

func (c *compactGuardBases) rememberEntry(entry compactGuardBase) {
	base := entry.record
	id := base.Authority.Entity
	if identity(base.Authority) != c.actor || base.State.ID != id || base.Deleted || base.Migration != nil ||
		len(base.Timers) != 0 || entry.guard < base.Revision || base.Revision <= 0 {
		return
	}
	if entry.stopped {
		if !entry.rebased || !stableWorkRow(base, c.actor.Node) {
			return
		}
	} else if !supportsCompactMotion(base) {
		return
	}
	previous, exists := c.rows[id]
	if exists && previous.guard >= entry.guard {
		return
	}
	if (!exists && len(c.rows) >= maxCompactGuardBases) || entry.size > maxCompactBaseBytes-c.bytes+previous.size {
		return
	}
	if c.rows == nil {
		c.rows = make(map[foundation.EntityID]compactGuardBase)
	}
	c.rows[id] = entry
	c.bytes += entry.size - previous.size
}

// Plan one pair of exact keys per cached cohort. The marker reader may
// omit these optional reads when its departure probes use the budget.
func (s *Store) compactGuardSampleKeys(base *eventWorkMarkers, prior *workCache, actor mesh.Identity) []string {
	if base == nil || base.rows == nil || prior == nil || prior.compactGuardBases == nil ||
		prior.compactGuardBases.actor != actor || base.clusterID == 0 ||
		prior.clusterID != base.clusterID || prior.revision != base.revision {
		return nil
	}
	ids := make([]foundation.EntityID, 0, len(prior.compactGuardBases.rows))
	for id := range prior.compactGuardBases.rows {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	const keyLimit = authoritykv.MaxReadBatch - 4 // Prefix count, changes, member and topology.
	keys := make([]string, 0, min(2*len(ids), keyLimit))
	for i, id := range ids {
		if i != 0 && s.motionPages.pageGroup(id) == s.motionPages.pageGroup(ids[i-1]) {
			continue
		}
		if len(keys)+2 > keyLimit {
			break
		}
		keys = append(keys, s.motionPages.pageKey(actor.Node, id), s.motionPages.baseGuardKey(actor.Node, id))
	}
	return keys
}

// Use a cohort only when every exact candidate in that cohort has a
// retained base proved by the current guard. This keeps a page's write
// witnesses from mixing the fused read and a later canonical read.
func (s *Store) reuseCompactGuardBases(result *WorkSnapshot, exact []int, old, next *workCache,
	values []authoritykv.Value, confirmed map[string]confirmedWorkPage, stopMarkers workMarkerRevisions, stats *WorkTickSampleStats,
	stops *coldVelocityStopSample,
) ([]int, error) {
	if len(exact) == 0 || len(values) == 0 || old == nil || old.compactGuardBases == nil ||
		old.compactGuardBases.actor != next.compactGuardBases.actor {
		return exact, nil
	}
	cache := old.compactGuardBases
	pages := s.motionPages
	raw := make(map[string]authoritykv.Value, len(values))
	for _, row := range values {
		raw[row.Key] = row
	}
	misses := exact[:0]
	for len(exact) != 0 {
		id := result.Indexed[exact[0]]
		group := pages.pageGroup(id)
		limit := 1
		for limit < len(exact) && pages.pageGroup(result.Indexed[exact[limit]]) == group {
			limit++
		}
		cohort := exact[:limit]
		exact = exact[limit:]
		guardKey := pages.baseGuardKey(cache.actor.Node, id)
		guard := raw[guardKey]
		proved := validWorkBaseGuard(guard)
		for _, index := range cohort {
			id := result.Indexed[index]
			entry, ok := cache.rows[id]
			if !ok || entry.guard != guard.Revision ||
				(entry.stopped && (old.clusterID == 0 || old.clusterID != next.clusterID ||
					stopMarkers.at(index, id) != entry.record.Revision)) {
				proved = false
				break
			}
		}
		if !proved {
			misses = append(misses, cohort...)
			continue
		}
		pageKey := pages.pageKey(cache.actor.Node, id)
		var page motionPageValue
		if reuse, found := confirmed[pageKey]; found {
			page = reuse.value
			stats.ConfirmedMotionPages++
			stats.ConfirmedMotionBytes += reuse.bytes
		} else {
			var err error
			page, err = pages.decodePageValue(pageKey, raw[pageKey], id)
			if err != nil {
				return nil, err
			}
		}
		page.baseGuard = authoritykv.Check{Key: guardKey, Revision: guard.Revision}
		for _, index := range cohort {
			base := cache.rows[result.Indexed[index]]
			record, err := pages.applyPage(base.record, page)
			if err != nil {
				return nil, err
			}
			key := s.recordKey(record.Authority.Entity)
			if base.stopped {
				if stops != nil {
					stops.remember(record, page)
				}
				// The record passed the stationary predicate at acknowledgement and
				// still has its exact marker. Return a copy even if the cache is full.
				entry := cachedWorkRow{
					record: record, marker: record.Revision, size: base.size - len(pages.physicalRecordKey(key)),
				}
				next.remember(record.Authority.Entity, entry)
				result.Records[index] = entry.clone()
				stats.CompactGuardReuseStoppedRows++
				continue
			}
			record = s.captureMotion(record, key)
			record.tickBase.physicalBase = authoritykv.Check{Key: pages.physicalRecordKey(key), Revision: base.record.Revision}
			record.tickBase.compactPage = page
			result.Records[index] = record
			next.compactGuardBases.rememberEntry(base)
			if base.rebased {
				stats.CompactGuardReuseRebasedRows++
			}
		}
		stats.CompactGuardReuseRows += len(cohort)
	}
	return misses, nil
}
