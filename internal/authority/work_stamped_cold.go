package authority

import (
	"slices"

	"distributed_world_engine/engine/foundation"
)

// StampedColdLayout identifies an immutable set of individually checked cold
// rows. It contains no writer or membership authority.
type StampedColdLayout struct {
	entries []*cachedWorkRow
	misses  []int
	slots   []uint64
}

type stampedColdPlan struct {
	layout  *StampedColdLayout
	markers []eventWorkMarker
	shards  *coldWorkShards
	cell    foundation.CellID
}

// A single acknowledged successor changed only slots already requiring
// exact reads. The shared pointer must be present in both publications.
type stampedColdAck struct {
	previous *eventWorkMarker
	layout   *StampedColdLayout
	stamp    int64
	member   int64
	topology int64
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
) (*StampedColdLayout, []int) {
	plan := s.stampedCold
	if plan == nil || plan.cell != cell || old.shards != plan.shards ||
		len(markers.rows) != len(plan.markers) {
		return nil, nil
	}
	if &markers.rows[0] != &plan.markers[0] {
		ack := markers.coldAck
		if ack == nil || ack != old.coldAck || ack.layout != plan.layout || ack.previous != &plan.markers[0] ||
			ack.stamp != old.revision {
			return nil, nil
		}
		stats.stampedColdAckReused = true
	}
	layout := plan.layout
	stats.MarkerRosterColdShardsShared = next.shards.share(old.shards)
	next.bytes = old.bytes
	snapshot.coldShards, snapshot.coldSlots = old.shards, layout.slots
	var retained bool
	snapshot.Records, retained = s.sampleStampedRecords(len(snapshot.Indexed), rowLimit, layout, markers.scratchFence)
	stats.StampedColdRowsReused = len(layout.entries) - len(layout.misses)
	if retained {
		stats.StampedColdScratchRowsReused = stats.StampedColdRowsReused
	} else {
		for i, entry := range layout.entries {
			if entry != nil {
				snapshot.Records[i] = coldScalarRecord(entry.record)
			}
		}
	}
	return layout, slices.Clone(layout.misses)
}

func buildStampedColdLayout(snapshot *WorkSnapshot, old *coldWorkShards, exact []int) *StampedColdLayout {
	if len(snapshot.Indexed)-len(exact) != old.count || old.count == 0 || snapshot.coldSlots == nil {
		return nil
	}
	layout := &StampedColdLayout{
		entries: make([]*cachedWorkRow, len(snapshot.Indexed)),
		misses:  slices.Clone(exact),
		slots:   snapshot.coldSlots,
	}
	miss := 0
	for i, id := range snapshot.Indexed {
		if miss < len(exact) && exact[miss] == i {
			miss++
			continue
		}
		if layout.slots[i/64]&(uint64(1)<<(i%64)) == 0 {
			return nil
		}
		layout.entries[i] = old.ref(id)
		if layout.entries[i] == nil {
			return nil
		}
	}
	return layout
}

func (w WorkSnapshot) StampedColdLayout() *StampedColdLayout { return w.stampedCold }

// SameStampedColdRow is called only after publishing this very layout once.
// A committed cold start can replace a row within a Tick before projection.
func (l *StampedColdLayout) SameStampedColdRow(index int, row *Record) bool {
	if entry := l.entries[index]; entry != nil {
		return entry.record.Revision == row.Revision && entry.record.Authority.Entity == row.Authority.Entity
	}
	return false
}
