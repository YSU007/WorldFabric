package authority

import "maps"

// compactGuardSample binds a writer to the immutable work cache it sampled.
// A later sample owns its own cache. Commit acknowledgements cannot replace it.
type compactGuardSample struct {
	index *WorkIndex
	cache *workCache
}

type compactGuardBaseWrite struct {
	index      int
	priorGuard int64
	size       int
}

// rebase uses the confirmed mixed transaction's old guard comparisons and
// exact base writes. No page or marker state is carried forward by this hint.
// The next sample still verifies each advanced guard with a fresh page read.
func (p *compactGuardSample) rebase(revision int64, results []Record, writes []compactGuardBaseWrite) {
	old := p.cache
	if p.index.cached.Load() != old || p.index.stickyLineage.err() != nil {
		return
	}
	cache := *old.compactGuardBases
	cache.rows = maps.Clone(cache.rows)
	pages := p.index.store.motionPages
	advanced := make(map[uint64]int64, len(writes))
	for _, write := range writes {
		id := results[write.index].Authority.Entity
		advanced[pages.pageGroup(id)] = write.priorGuard
		// Remove changed bases before advancing any unchanged witnesses.
		// A replacement that exceeds the cache budget must leave a miss.
		cache.bytes -= cache.rows[id].size
		delete(cache.rows, id)
	}
	for id, base := range cache.rows {
		if prior := advanced[pages.pageGroup(id)]; prior > 0 && prior == base.guard {
			base.guard = revision
			base.rebased = true
			cache.rows[id] = base
		}
	}
	for _, write := range writes {
		base := results[write.index]
		base.Revision = revision
		cache.rememberEntry(compactGuardBase{record: base, guard: revision, size: write.size, rebased: true})
	}
	next := *old
	next.compactGuardBases = &cache
	if p.index.cached.CompareAndSwap(old, &next) {
		p.cache = &next
	}
}
