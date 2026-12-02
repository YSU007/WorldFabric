package authority

import (
	"slices"

	"distributed_world_engine/engine/foundation"
)

// StampedColdLayout identifies an immutable set of individually checked cold
// rows. It contains no writer or membership authority.
type StampedColdLayout struct {
	count  int
	pages  [][]*cachedWorkRow
	token  *stampedColdToken
	parent *stampedColdToken
	misses []int
	slots  []uint64
}

const (
	stampedColdEntriesPerPage = 256
	maxStampedColdDirtySlots  = 8
	maxStampedColdDirtyShards = 4
	maxStampedColdCopiedRows  = 4096
)

type stampedColdToken byte

func newStampedColdLayout(count int) *StampedColdLayout {
	layout := &StampedColdLayout{
		count: count, pages: make([][]*cachedWorkRow, (count+stampedColdEntriesPerPage-1)/stampedColdEntriesPerPage),
		token: new(stampedColdToken),
	}
	for i := range layout.pages {
		layout.pages[i] = make([]*cachedWorkRow, min(stampedColdEntriesPerPage, count-i*stampedColdEntriesPerPage))
	}
	return layout
}

func (l *StampedColdLayout) entry(index int) *cachedWorkRow {
	return l.pages[index/stampedColdEntriesPerPage][index%stampedColdEntriesPerPage]
}

type stampedColdPlan struct {
	layout  *StampedColdLayout
	markers []eventWorkMarker
	shards  *coldWorkShards
	cell    foundation.CellID
}

// A single acknowledged successor can nominate previously cold slots for
// exact reads. The same witness must be present in both publications.
type stampedColdAck struct {
	previous *eventWorkMarker
	layout   *stampedColdToken
	stamp    int64
	member   int64
	topology int64
	dirty    []stampedColdChange
}

type stampedColdChange struct {
	index    int
	id       foundation.EntityID
	revision int64
}

func (s *WorkTickScratch) canPlanStampedCold(markers eventMarkerRead, old, next *workCache, topology *WorkTickTopology) bool {
	if s == nil || !s.stampedColdEnabled || !markers.rosterStamped ||
		len(markers.rows) < 1024 || topology == nil || topology.scalarColdCell == "" ||
		old == nil || next == nil || old.shards == nil || next.shards == nil {
		return false
	}
	limit := next.rowLimit
	if limit == 0 {
		limit = maxWorkCacheRows
	}
	return len(markers.rows) <= limit &&
		old.rowLimit == next.rowLimit && old.node == next.node && old.clusterID == next.clusterID &&
		old.revision <= next.revision && old.incarnation == topology.actor.Incarnation &&
		old.incarnation == next.incarnation && next.clusterID != 0 && next.incarnation != "" &&
		!old.timerProofs && !next.timerProofs && !old.settledProofs && !next.settledProofs
}

func (s *WorkTickScratch) reuseStampedCold(snapshot *WorkSnapshot, markers eventMarkerRead, old, next *workCache, cell foundation.CellID,
	rowLimit int, stats *WorkTickSampleStats,
) (*StampedColdLayout, []int, []stampedColdChange) {
	plan := s.stampedCold
	if plan == nil || plan.cell != cell || old.shards != plan.shards ||
		len(markers.rows) != len(plan.markers) {
		return nil, nil, nil
	}
	layout := plan.layout
	var dirty []stampedColdChange
	if &markers.rows[0] != &plan.markers[0] {
		ack := markers.coldAck
		if ack == nil || ack != old.coldAck || ack.layout != layout.token || ack.previous != &plan.markers[0] ||
			ack.stamp != old.revision {
			return nil, nil, nil
		}
		dirty = ack.dirty
		if len(dirty) != 0 {
			var ok bool
			layout, ok = trimStampedCold(layout, dirty, plan.markers, markers.rows, old, next, stats)
			if !ok {
				return nil, nil, nil
			}
			stats.stampedColdDirtyReused = true
		}
		stats.stampedColdAckReused = true
	}
	if len(dirty) == 0 {
		stats.MarkerRosterColdShardsShared = next.shards.share(old.shards)
		next.bytes = old.bytes
	}
	snapshot.coldShards, snapshot.coldSlots = next.shards, layout.slots
	var retained bool
	snapshot.Records, retained = s.sampleStampedRecords(len(snapshot.Indexed), rowLimit, layout, markers.scratchFence)
	stats.StampedColdRowsReused = layout.count - len(layout.misses)
	if retained {
		stats.StampedColdScratchRowsReused = stats.StampedColdRowsReused
	} else {
		for pageIndex, page := range layout.pages {
			for i, entry := range page {
				if entry != nil {
					snapshot.Records[pageIndex*stampedColdEntriesPerPage+i] = coldScalarRecord(entry.record)
				}
			}
		}
	}
	// Newly dirty slots must bypass guard and prefetch shortcuts on this
	// sample. The caller merges them back before reading the physical keys.
	return layout, slices.Clone(plan.layout.misses), dirty
}

// Check every changed slot and the real copy cost before detaching anything.
// WorkSnapshot and the cache publish immutable buckets and entry pages.
func trimStampedCold(layout *StampedColdLayout, dirty []stampedColdChange,
	before, after []eventWorkMarker, old, next *workCache, stats *WorkTickSampleStats,
) (*StampedColdLayout, bool) {
	if len(dirty) > maxStampedColdDirtySlots {
		return nil, false
	}
	var buckets [coldWorkShardCount]bool
	var bucketCount, copied, removedBytes int
	lastIndex := -1
	for _, change := range dirty {
		i := change.index
		if i <= lastIndex || i >= layout.count || before[i].id != change.id || after[i] != (eventWorkMarker{id: change.id, revision: change.revision}) {
			return nil, false
		}
		lastIndex = i
		entry := layout.entry(i)
		shard := coldWorkShard(change.id)
		if entry == nil || entry != old.shards.ref(change.id) || entry.marker != before[i].revision ||
			entry.marker >= change.revision || layout.slots[i/64]&(uint64(1)<<(i%64)) == 0 {
			return nil, false
		}
		removedBytes += entry.size
		if !buckets[shard] {
			buckets[shard] = true
			bucketCount++
			copied += len(old.shards.rows[shard])
			if bucketCount > maxStampedColdDirtyShards || copied > maxStampedColdCopiedRows {
				return nil, false
			}
		}
	}

	result := *layout
	result.parent, result.token = layout.token, new(stampedColdToken)
	result.pages = slices.Clone(layout.pages)
	result.misses = mergeStampedColdMisses(layout.misses, dirty)
	result.slots = slices.Clone(layout.slots)
	stats.MarkerRosterColdShardsShared = next.shards.share(old.shards) - bucketCount
	next.bytes = old.bytes - removedBytes
	lastPage := -1
	for _, change := range dirty {
		i := change.index
		page := i / stampedColdEntriesPerPage
		if page != lastPage {
			result.pages[page] = slices.Clone(result.pages[page])
			lastPage = page
		}
		result.pages[page][i%stampedColdEntriesPerPage] = nil
		result.slots[i/64] &^= uint64(1) << (i % 64)
		next.shards.remove(change.id)
	}
	return &result, true
}

func mergeStampedColdMisses(exact []int, dirty []stampedColdChange) []int {
	merged := make([]int, 0, len(exact)+len(dirty))
	for _, change := range dirty {
		before, _ := slices.BinarySearch(exact, change.index)
		merged = append(merged, exact[:before]...)
		merged = append(merged, change.index)
		exact = exact[before:]
	}
	return append(merged, exact...)
}

func buildStampedColdLayout(snapshot *WorkSnapshot, old *coldWorkShards, exact []int) *StampedColdLayout {
	if len(snapshot.Indexed)-len(exact) != old.count || old.count == 0 || snapshot.coldSlots == nil {
		return nil
	}
	layout := newStampedColdLayout(len(snapshot.Indexed))
	layout.misses = slices.Clone(exact)
	layout.slots = snapshot.coldSlots
	miss := 0
	for i, id := range snapshot.Indexed {
		if miss < len(exact) && exact[miss] == i {
			miss++
			continue
		}
		if layout.slots[i/64]&(uint64(1)<<(i%64)) == 0 {
			return nil
		}
		entry := old.ref(id)
		if entry == nil {
			return nil
		}
		layout.pages[i/stampedColdEntriesPerPage][i%stampedColdEntriesPerPage] = entry
	}
	return layout
}

func (w WorkSnapshot) StampedColdLayout() *StampedColdLayout { return w.stampedCold }

// StampedColdPublication identifies a complete indexed roster and the controls
// checked for it. A trim shares the indexed IDs and retains only the token of
// its direct parent. It never admits an unacknowledged roster or a new member.
type StampedColdPublication struct {
	layout *StampedColdLayout
	fence  stampedColdScratchFence
}

func (w WorkSnapshot) StampedColdPublication() StampedColdPublication {
	layout := w.stampedCold
	if layout == nil || layout.count == 0 || !w.scratchFence.valid() || len(w.Records) != layout.count || len(w.Indexed) != layout.count ||
		&w.Indexed[0] != w.stampedIndexed {
		return StampedColdPublication{}
	}
	return StampedColdPublication{layout: layout, fence: w.scratchFence}
}

// Follows reports whether every scalar slot still admitted by this publication
// was present in the previous one. Removed cold slots must be read exactly.
func (p StampedColdPublication) Follows(previous StampedColdPublication) bool {
	return p.layout != nil && previous.layout != nil && p.fence == previous.fence &&
		(p.layout == previous.layout || p.layout.parent == previous.layout.token)
}

// SameStampedColdRow is called only after publishing this very layout once.
// A committed cold start can replace a row within a Tick before projection.
func (l *StampedColdLayout) SameStampedColdRow(index int, row *Record) bool {
	if entry := l.entry(index); entry != nil {
		return entry.record.Revision == row.Revision && entry.record.Authority.Entity == row.Authority.Entity
	}
	return false
}
