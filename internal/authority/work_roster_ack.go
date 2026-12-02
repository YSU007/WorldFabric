package authority

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"distributed_world_engine/internal/authoritykv"
)

type rosterStampRead struct {
	cluster         uint64
	observed, stamp int64
}

type rosterAckTransactionMetrics struct {
	attempt, confirmed, compareMiss, budgetSkip, unknown atomic.Uint64
}

type rosterAckMetrics struct {
	stop, cold                                            rosterAckTransactionMetrics
	publish, publishMiss, cachePublishMiss                atomic.Uint64
	coldLayoutReuse, coldLayoutDirtyReuse                 atomic.Uint64
	coldStopEligible, coldStopConfirmed, coldStopFallback atomic.Uint64
}

// RosterAckMetrics returns bounded cumulative observations for this Worker.
func (w *WorkIndex) RosterAckMetrics() map[string]uint64 {
	m := &w.rosterAckMetrics
	counts := map[string]uint64{
		"stop_attempt": m.stop.attempt.Load(), "stop_confirmed": m.stop.confirmed.Load(),
		"stop_compare_miss": m.stop.compareMiss.Load(), "stop_budget_skip": m.stop.budgetSkip.Load(), "stop_unknown": m.stop.unknown.Load(),
		"cold_attempt": m.cold.attempt.Load(), "cold_confirmed": m.cold.confirmed.Load(),
		"cold_compare_miss": m.cold.compareMiss.Load(), "cold_budget_skip": m.cold.budgetSkip.Load(), "cold_unknown": m.cold.unknown.Load(),
		"publish": m.publish.Load(), "publish_miss": m.publishMiss.Load(), "cache_publish_miss": m.cachePublishMiss.Load(),
		"cold_layout_reuse": m.coldLayoutReuse.Load(), "cold_layout_dirty_reuse": m.coldLayoutDirtyReuse.Load(),
	}
	if w.coldStopProof {
		counts["cold_stop_eligible"] = m.coldStopEligible.Load()
		counts["cold_stop_confirmed"] = m.coldStopConfirmed.Load()
		counts["cold_stop_fallback"] = m.coldStopFallback.Load()
	}
	return counts
}

// EnableRosterWriteAcknowledgements enables a single Worker's Tick witness.
// Call before attaching concurrent readers to the index.
func (w *WorkIndex) EnableRosterWriteAcknowledgements() {
	w.ackRosterStamp = w.store.stickyMotionRosterStamp
}

// A cursor is private to one Tick. Stop and cold-start writes run in order.
type rosterWriteCursor struct {
	mu              sync.Mutex
	index           *WorkIndex
	base            *eventWorkMarkers
	cache           *workCache
	stamp, revision int64
	changes         map[int]int64
	blocked         bool
	coldLayout      *StampedColdLayout
}

func (w *WorkIndex) rosterWriteCursor(sample *eventWorkMarkers, cache *workCache, read rosterStampRead, layout *StampedColdLayout) *rosterWriteCursor {
	base := w.stickyMarkers.Load()
	if read.stamp <= 0 || base == nil || base.rows == nil || base.node != sample.node ||
		base.clusterID != read.cluster || base.revision != sample.revision || base.revision < read.observed {
		return nil
	}
	cursor := &rosterWriteCursor{index: w, base: base, cache: cache, stamp: read.stamp, revision: base.revision}
	if layout != nil && len(base.rows) == layout.count && len(base.rows) == len(sample.rows) &&
		&base.rows[0] == &sample.rows[0] {
		cursor.coldLayout = layout
	}
	return cursor
}

// tryRosterWrite returns handled=false only if it did not send a transaction
// or the requested cluster explicitly rejected its comparisons without writing.
// The caller can then use its ordinary fenced transaction unchanged.
func (s *Store) tryRosterWrite(ctx context.Context, cursor *rosterWriteCursor, checks []authoritykv.Check,
	writes, stamps []authoritykv.Write, encodedBytes int, cold bool,
) (handled bool, revision int64, err error) {
	return s.tryRosterWriteAfter(ctx, cursor, checks, writes, stamps, encodedBytes, cold, 0)
}

func (s *Store) tryRosterWriteAfter(ctx context.Context, cursor *rosterWriteCursor, checks []authoritykv.Check,
	writes, stamps []authoritykv.Write, encodedBytes int, cold bool, minimumRevision int64,
) (handled bool, revision int64, err error) {
	if cursor == nil || len(stamps) != 1 {
		return false, 0, nil
	}
	cursor.mu.Lock()
	defer cursor.mu.Unlock()
	if cursor.blocked || cursor.index.stickyMarkers.Load() != cursor.base {
		return false, 0, nil
	}
	backend, ok := s.motionPages.revisions.(authoritykv.ClusterRevisionStore)
	if !ok || stamps[0].Key != s.workRosterStampKey(cursor.base.node) {
		return false, 0, nil
	}
	metric := &cursor.index.rosterAckMetrics.stop
	if cold {
		metric = &cursor.index.rosterAckMetrics.cold
	}
	if len(checks)+2 > maxMotionOperationsPerList || encodedBytes+len(s.placementWriteFence.Key)+len(stamps[0].Key) > maxMotionBytes {
		metric.budgetSkip.Add(1)
		return false, 0, nil
	}
	var refreshed []int
	prefix := s.workPrefix(cursor.base.node)
	for _, write := range writes {
		if !strings.HasPrefix(write.Key, s.prefix+workMarkerStem) {
			continue
		}
		marker, valid := decodeWorkMarker(prefix, authoritykv.Value{Key: write.Key, Data: write.Data, Revision: cursor.stamp}, cursor.stamp)
		index, found := findEventMarker(cursor.base.rows, marker.id)
		if !valid || !found || write.Delete || write.LeaseID != 0 {
			return false, 0, nil
		}
		refreshed = append(refreshed, index)
	}
	if len(refreshed) == 0 {
		return false, 0, nil
	}
	if err := cursor.index.stickyLineage.err(); err != nil {
		return true, 0, err
	}
	checks = append(checks, authoritykv.Check{Key: stamps[0].Key, Revision: cursor.stamp}, s.placementWriteFence)
	floor := max(cursor.revision, minimumRevision)
	for _, check := range checks {
		floor = max(floor, check.Revision)
	}
	metric.attempt.Add(1)
	applied, revision, err := backend.TransactRevisionForCluster(ctx, cursor.base.clusterID, checks, append(writes, stamps...))
	if !applied && revision == 0 && err == nil {
		cursor.blocked = true
		metric.compareMiss.Add(1)
		return false, 0, nil
	}
	if err != nil || !applied || revision <= floor {
		cursor.blocked = true
		metric.unknown.Add(1)
		if errors.Is(err, authoritykv.ErrClusterChanged) {
			err = errors.Join(err, cursor.index.stickyLineage.reject())
		}
		// There was no definitive rejection that would admit a replay.
		return true, 0, errors.Join(authoritykv.ErrResultUnknown, err)
	}
	metric.confirmed.Add(1)
	if cursor.changes == nil {
		cursor.changes = make(map[int]int64)
	}
	for _, index := range refreshed {
		cursor.changes[index] = revision
	}
	cursor.stamp, cursor.revision = revision, revision
	return true, revision, nil
}

// PublishRosterAcknowledgements installs the Tick's confirmed marker changes
// once. A newer inventory or guard cache wins the publication race.
func (p *WorkTickTopology) PublishRosterAcknowledgements(writer *MotionWriter) {
	if p == nil || p.rosterAck == nil {
		return
	}
	cursor := p.rosterAck
	sameWriter := writer != nil && writer.rosterAck == cursor
	if sameWriter {
		writer.compactMu.Lock()
		defer writer.compactMu.Unlock()
	}
	cursor.mu.Lock()
	defer cursor.mu.Unlock()
	cache := cursor.cache
	if sameWriter && writer.compactGuardSample.index == cursor.index {
		cache = writer.compactGuardSample.cache
	}
	if cursor.blocked || len(cursor.changes) == 0 || cursor.index.stickyLineage.err() != nil {
		return
	}
	m := &cursor.index.rosterAckMetrics
	if cursor.index.cached.Load() != cache || cursor.index.stickyMarkers.Load() != cursor.base {
		m.publishMiss.Add(1)
		return
	}
	next := *cursor.base
	next.revision = cursor.revision
	next.rows = slices.Clone(next.rows)
	for index, revision := range cursor.changes {
		next.rows[index].revision = revision
	}
	next.coldAck = p.stampedColdAcknowledgement(cursor)
	if cursor.index.stickyMarkers.CompareAndSwap(cursor.base, &next) {
		m.publish.Add(1)
		// Preserve the marker/guard revision match when this is still the
		// cache used by the Tick. Readers in the gap fall back to exact reads.
		advanced := *cache
		advanced.revision = cursor.revision
		advanced.coldAck = next.coldAck
		if !cursor.index.cached.CompareAndSwap(cache, &advanced) {
			m.cachePublishMiss.Add(1)
		}
	} else {
		m.publishMiss.Add(1)
	}
}

// The durable receipt path checked every changed work marker and rejected
// inserts and deletes. A bounded set of changed cold slots can be removed
// from a successor layout only after the reader proves the paired witness.
func (p *WorkTickTopology) stampedColdAcknowledgement(cursor *rosterWriteCursor) *stampedColdAck {
	layout := cursor.coldLayout
	if layout == nil || len(cursor.changes) > maxEventMarkerChanges {
		return nil
	}
	var dirty []stampedColdChange
	for index, revision := range cursor.changes {
		if layout.entry(index) != nil {
			if len(dirty) == maxStampedColdDirtySlots {
				return nil
			}
			dirty = append(dirty, stampedColdChange{index: index, id: cursor.base.rows[index].id, revision: revision})
		}
	}
	slices.SortFunc(dirty, func(a, b stampedColdChange) int { return cmp.Compare(a.index, b.index) })
	member := p.reads.values[p.store.memberKey(p.actor.Node)].Revision
	topology := p.reads.values[p.store.topologyKey()].Revision
	if member <= 0 || topology <= 0 {
		return nil
	}
	return &stampedColdAck{
		previous: &cursor.base.rows[0], layout: layout.token, stamp: cursor.stamp, member: member, topology: topology, dirty: dirty,
	}
}
