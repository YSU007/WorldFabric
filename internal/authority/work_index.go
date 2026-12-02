package authority

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var (
	ErrWorkIndexRequired = errors.New("authority namespace requires scoped_work_index")
	ErrWorkIndexSchema   = errors.New("invalid durable work index schema")
	ErrWorkIndexBackend  = errors.New("authority backend does not support scoped work reads")
)

const workIndexBatch = 24
const workMarkerStem = "work/v1/"

var workIndexV1 = []byte{1}

type workRecipients struct {
	nodes    [2]foundation.NodeID
	refresh  bool
	event    eventWorkMembership
	eventErr error
}

// workTargets follows the durable tick's ownership and ready-target rules.
// Owner keys are attached to Node IDs so recovery after a restart still sees
// the old incarnation. Target incarnation checking stays on the canonical row.
func workTargets(r Record) workRecipients {
	if r.Deleted {
		return workRecipients{}
	}
	targets := workRecipients{
		nodes:   [2]foundation.NodeID{r.Authority.Node},
		refresh: refreshWorkRow(r),
	}
	if m := r.Migration; m != nil && m.Target.Node != r.Authority.Node {
		switch m.Stage {
		case TargetReady, Committing, Recovering:
			targets.nodes[1] = m.Target.Node
		}
	}
	targets.event, targets.eventErr = classifyEventWork(r)
	return targets
}

func (s *Store) workSchemaKey() string {
	return s.prefix + "work-schema"
}

func (s *Store) workPrefix(node foundation.NodeID) string {
	return s.prefix + workMarkerStem + part(string(node)) + "/"
}

func (s *Store) workKey(node foundation.NodeID, id foundation.EntityID) string {
	return s.workPrefix(node) + idPart(id)
}

func (s *Store) workUpdates(dst []authoritykv.Write, before workRecipients, after Record) []authoritykv.Write {
	return s.appendScopeWork(dst, before, workTargets(after), after.Authority)
}

func (s *Store) appendScopeWork(dst []authoritykv.Write, before, targets workRecipients, owner mesh.Authority) []authoritykv.Write {
	id := owner.Entity
	for _, node := range before.nodes {
		if node != "" && !slices.Contains(targets.nodes[:], node) {
			dst = append(dst, authoritykv.Write{Key: s.workKey(node, id), Delete: true})
		}
	}
	for _, node := range targets.nodes {
		refresh := node == owner.Node && (before.refresh || targets.refresh)
		if node != "" && (refresh || !slices.Contains(before.nodes[:], node)) {
			dst = append(dst, authoritykv.Write{Key: s.workKey(node, id), Data: workIndexV1})
		}
	}
	return dst
}

// WorkIndex is available once all canonical records have been indexed. A
// deployment changing the index format must stop older writers before opening
// the new schema and leave only compatible writers running.
type WorkIndex struct {
	store              *Store
	revisioned         bool
	timerRevisioned    bool
	settledRevisioned  bool
	deadlineRevisioned bool
	cacheRows          int
	cached             atomic.Pointer[workCache]
	motionHints        atomic.Pointer[motionHintBatch]
	markerWatch        atomic.Pointer[eventMarkerWatch]
	eventMarkers       atomic.Pointer[eventWorkMarkers]
	stickyMarkers      atomic.Pointer[eventWorkMarkers]
	ackRosterStamp     bool
	coldStopProof      bool
	shardedColdRoster  bool
	rosterAckMetrics   rosterAckMetrics
	stickyLineage      stickyWorkLineage
	departureHints     eventMarkerDepartures
	stickyDepartures   eventMarkerDepartures
	eventCursor        eventWindowCursor
}

// WorkSnapshot contains the exact candidate membership at Revision. Indexed
// is read-only and contains the membership in ascending EntityID order. A
// canonical row may describe a newer owner or migration after the index
// snapshot. Consumers still validate ownership and revisions on use.
type WorkSnapshot struct {
	Records  []Record
	Indexed  []foundation.EntityID
	Revision int64

	// The dedicated V2 worker sample supplies scalar rows. Its slots are
	// private, and the underlying cache remains immutable after publication.
	coldRows       map[foundation.EntityID]cachedWorkRow
	coldShards     *coldWorkShards
	coldSlots      []uint64
	stampedCold    *StampedColdLayout
	stampedIndexed *foundation.EntityID
	scratchBorrow  uint64
	scratchFence   stampedColdScratchFence
}

// PublicViewAt returns a detached public view of a sampled record even when
// the worker sampled only its scalar fields.
func (w WorkSnapshot) PublicViewAt(i int) (entity.View, error) {
	record := w.Records[i]
	if w.coldSlots != nil && w.coldSlots[i/64]&(uint64(1)<<(i%64)) != 0 && record.State.Components == nil &&
		w.Indexed[i] == record.Authority.Entity {
		var entry cachedWorkRow
		if w.coldShards != nil {
			entry, _ = w.coldShards.row(record.Authority.Entity)
		} else {
			entry = w.coldRows[record.Authority.Entity]
		}
		cached := entry.record
		if record.Revision == cached.Revision && record.Authority == cached.Authority &&
			record.State.ID == cached.State.ID && record.State.ViewVersion == cached.State.ViewVersion {
			record.State.Components = cached.State.Components
		}
	}
	return record.State.PublicView()
}

func (w *WorkSnapshot) setColdRow(i int, row Record, cache *workCache) {
	if w.coldSlots == nil {
		w.coldRows = cache.rows
		w.coldShards = cache.shards
		w.coldSlots = make([]uint64, (len(w.Records)+63)/64)
	}
	w.coldSlots[i/64] |= uint64(1) << (i % 64)
	w.Records[i] = coldScalarRecord(row)
}

func coldScalarRecord(row Record) Record {
	row.State.Components = nil
	row.Timers = nil
	row.tickBase = nil
	return row
}

func (w *WorkIndex) List(ctx context.Context, node foundation.NodeID, forMotion bool) (WorkSnapshot, error) {
	return w.list(ctx, node, forMotion, nil, nil, nil)
}

// EnableShardedColdRoster configures the optional per-bucket cold cache. Call
// before this handle starts serving samples.
func (w *WorkIndex) EnableShardedColdRoster() {
	w.shardedColdRoster = true
}

func (w *WorkIndex) list(ctx context.Context, node foundation.NodeID, forMotion bool,
	tickTopology *WorkTickTopology, stats *WorkTickSampleStats, scratch *WorkTickScratch,
) (WorkSnapshot, error) {
	if !validName(string(node)) {
		return WorkSnapshot{}, ErrNoMember
	}
	if err := w.stickyLineage.err(); err != nil {
		return WorkSnapshot{}, err
	}
	s := w.store
	backend, ok := s.kv.(authoritykv.ScopedStore)
	if !ok {
		return WorkSnapshot{}, ErrWorkIndexBackend
	}
	prefix := s.workPrefix(node)
	markerStore := backend
	if s.motionPages != nil {
		// Work markers retain their physical keys and format. The compact
		// record projection does not participate in this prefix scan.
		markerStore = s.motionPages.raw
	}
	readIndex := markerStore.ListRevision
	if paged, ok := markerStore.(authoritykv.PagedStore); ok && w.revisioned {
		readIndex = func(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
			// V2 reads compact markers. The backend pins the whole
			// snapshot and can reduce the page size if a response is large.
			return paged.ListRevisionWithPageSize(ctx, prefix, workTickMarkerPage)
		}
	}
	if stats != nil {
		stats.MarkerAttempted = true
	}
	var fused fusedWorkSnapshot
	var markerDelta eventMarkerRead
	var rosterStamp rosterStampRead
	var compactFusion compactWorkFusion
	var prefetchKeys []string
	var prior *workCache
	var err error
	trackHot := tickTopology != nil && tickTopology.fuse
	trackMarkers := tickTopology != nil && tickTopology.markerDelta
	markerBackend := w.markerDeltaBackend()
	identified, hasIdentity := markerBackend.(authoritykv.IdentifiedStore)
	trackStickyMarkers := tickTopology != nil && tickTopology.stickyMarkerDelta && hasIdentity
	_, supportsDelta := markerBackend.(authoritykv.PrefixChangesStore)
	trackMarkers = trackMarkers && supportsDelta
	trackStickyMarkers = trackStickyMarkers && supportsDelta
	compactSticky := s.motionPages != nil && tickTopology != nil && tickTopology.stickyMarkerDelta
	if compactSticky && !trackStickyMarkers {
		return WorkSnapshot{}, ErrWorkIndexBackend
	}
	var stickyBase *eventWorkMarkers
	if trackStickyMarkers {
		stickyBase = w.stickyMarkers.Load()
		if stickyBase != nil && stickyBase.node != node {
			stickyBase = nil
		}
	}
	if trackMarkers {
		markerDelta, err = w.readEventMarkerWatch(ctx, prefix, node, stats)
		if err == nil && !markerDelta.proved {
			markerDelta, err = w.readEventMarkerDelta(ctx, prefix, node, stats)
		}
	} else if compactSticky {
		if tickTopology.compactReadFusion {
			prior = w.cached.Load()
			markerDelta, compactFusion, err = w.readCompactWorkFusion(ctx, prefix, tickTopology.actor, stickyBase, prior, stats)
		}
		if err == nil && !markerDelta.proved {
			minimum := markerDelta.minimum
			var guardKeys []string
			if tickTopology.compactGuardReuse {
				prior = w.cached.Load()
				guardKeys = s.compactGuardSampleKeys(stickyBase, prior, tickTopology.actor)
			}
			markerDelta, err = w.readWorkRosterStamp(ctx, identified, stickyBase, guardKeys, stats)
			rosterStamp = markerDelta.rosterStamp
			if err == nil && !markerDelta.proved {
				minimum = max(minimum, markerDelta.minimum)
				markerDelta, err = w.readStickyMarkerWatch(ctx, prefix, stickyBase, guardKeys, markerDelta, stats)
			}
			if err == nil && !markerDelta.proved {
				minimum = max(minimum, markerDelta.minimum)
				markerDelta, err = w.readWorkMarkerDelta(ctx, prefix, node, stickyBase, stats, true, nil, guardKeys)
			}
			if err == nil {
				err = markerDelta.requireMinimum(minimum)
			}
		}
	} else if trackHot {
		prior = w.cached.Load()
		fused, err = w.readFusedWork(ctx, prefix, tickTopology, prior, stats)
		if err == nil && fused.revision == 0 && stickyBase != nil {
			markerDelta, err = w.readStickyMarkerWatch(ctx, prefix, stickyBase, nil, eventMarkerRead{}, stats)
		}
		if err == nil && !markerDelta.proved && fused.revision == 0 && stickyBase != nil && prior != nil &&
			prior.node == node && (prior.markers > workTickMarkerPage || len(prior.hot) > maxFusedWorkHot) {
			// Either limit can prevent the fused read. A large cold inventory
			// still has a complete same-cluster marker baseline.
			if tickTopology.stickyMarkerPrefetch && len(prior.hot) > maxFusedWorkHot &&
				stickyBase.rows != nil && stickyBase.clusterID != 0 &&
				stickyBase.clusterID == prior.clusterID {
				hot := prior.hot[:min(maxStickyMarkerPrefetch, len(prior.hot))]
				prefetchKeys = make([]string, len(hot))
				for i, id := range hot {
					prefetchKeys[i] = s.recordKey(id)
				}
			}
			minimum := markerDelta.minimum
			markerDelta, err = w.readWorkMarkerDelta(ctx, prefix, node, stickyBase, stats, false, prefetchKeys, nil)
			if err == nil {
				err = markerDelta.requireMinimum(minimum)
			}
		}
	}
	values, revision := fused.markers, fused.revision
	var clusterID uint64
	if markerDelta.proved {
		revision = markerDelta.snapshot.Revision
		if trackStickyMarkers {
			clusterID = markerDelta.snapshot.ClusterID
		}
	} else if err == nil && revision == 0 {
		var started time.Time
		if stats != nil {
			started = time.Now()
		}
		if trackStickyMarkers {
			var snapshot authoritykv.IdentifiedSnapshot
			snapshot, err = w.readStickyFull(ctx, identified, prefix)
			values, revision, clusterID = snapshot.Values, snapshot.Revision, snapshot.ClusterID
		} else {
			values, revision, err = readIndex(ctx, prefix)
		}
		if stats != nil {
			stats.MarkerRead += time.Since(started)
			stats.FullMarkerRows += len(values)
		}
		if err == nil && revision < markerDelta.minimum {
			err = ErrWorkIndexSchema
		}
	}
	if err == nil && stickyBase != nil && revision < stickyBase.revision {
		err = ErrWorkIndexSchema
	}
	markerCount := len(values)
	if markerDelta.proved {
		markerCount = len(markerDelta.rows)
	}
	if stats != nil {
		markerDone := time.Now()
		stats.MarkerRows = markerCount
		if err == nil {
			defer func() {
				// Canonical time measures consecutive read calls or
				// entire parallel waves without counting overlaps twice.
				stats.DecodeMerge += time.Since(markerDone) - stats.CanonicalRead
			}()
		}
	}
	if err != nil {
		return WorkSnapshot{}, err
	}
	result := WorkSnapshot{Revision: revision, Indexed: make([]foundation.EntityID, 0, markerCount)}
	var markers workMarkerRevisions
	if markerDelta.proved {
		// The proof's immutable, numerically sorted rows define Indexed.
		markers.roster = markerDelta.rows
		for _, row := range markerDelta.rows {
			result.Indexed = append(result.Indexed, row.id)
		}
	} else {
		if w.revisioned {
			markers.byID = make(map[foundation.EntityID]int64, markerCount)
		}
		for _, value := range values {
			marker, valid := decodeWorkMarker(prefix, value, revision)
			if !valid {
				return WorkSnapshot{}, ErrWorkIndexSchema
			}
			result.Indexed = append(result.Indexed, marker.id)
			if w.revisioned {
				markers.byID[marker.id] = marker.revision
			}
		}
		slices.Sort(result.Indexed)
	}
	var markerBaseline *eventWorkMarkers
	if trackMarkers || clusterID != 0 {
		markerBaseline = &eventWorkMarkers{node: node, revision: revision, clusterID: clusterID, rows: markerDelta.rows}
		if !markerDelta.proved && markerCount <= w.markerRetentionRows() {
			markerBaseline.rows = make([]eventWorkMarker, markerCount)
			for i, id := range result.Indexed {
				if i > 0 && id == result.Indexed[i-1] {
					return WorkSnapshot{}, ErrWorkIndexSchema
				}
				markerBaseline.rows[i] = eventWorkMarker{id: id, revision: markers.byID[id]}
			}
		}
	}
	var old, next *workCache
	changed, canFilter := backend.(authoritykv.ChangedStore)
	if w.revisioned || canFilter {
		old = prior
		if !trackHot && (tickTopology == nil || !tickTopology.compactReadFusion && !tickTopology.compactGuardReuse) {
			old = w.cached.Load()
		}
		if old != nil && (old.node != node || old.revision > revision || old.clusterID != clusterID ||
			old.shards != nil && (tickTopology == nil || old.incarnation != tickTopology.actor.Incarnation)) {
			old = nil
		}
		next = &workCache{node: node, revision: revision, clusterID: clusterID, trackHot: trackHot, markers: len(result.Indexed), rowLimit: w.cacheRows}
		next.timerProofs = w.timerRevisioned && trackMarkers && !forMotion
		next.settledProofs = w.settledRevisioned && next.timerProofs
		if next.settledProofs {
			next.incarnation = tickTopology.actor.Incarnation
		}
		if w.shardedColdRoster && s.stickyMotionRosterStamp && compactSticky && !next.timerProofs &&
			clusterID != 0 && markerDelta.proved && markerBaseline.rows != nil {
			next.shards = &coldWorkShards{}
			next.incarnation = tickTopology.actor.Incarnation
		}
	}
	var layout *StampedColdLayout
	var exact, retained []int
	var dirty []stampedColdChange
	rowLimit := max(baseWorkTickScratchRows, w.cacheRows)
	planCold := scratch.canPlanStampedCold(markerDelta, old, next, tickTopology)
	if planCold {
		layout, exact, dirty = scratch.reuseStampedCold(&result, markerDelta, old, next, tickTopology.scalarColdCell, rowLimit, stats)
	}
	if layout == nil {
		result.Records = scratch.sampleRecords(len(result.Indexed), rowLimit)
		exact, retained = w.reuseCachedWorkRows(&result, old, next, markers, markerDelta.rosterStamped, tickTopology, stats)
		if planCold {
			layout = buildStampedColdLayout(&result, old.shards, exact)
		}
	}
	if len(retained) != 0 {
		read := func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
			rows, readRevision, err := changed.GetManyAfter(ctx, keys, old.revision)
			if errors.Is(err, authoritykv.ErrReadMissing) || (err == nil && readRevision < result.Revision) {
				return nil, ErrWorkIndexSchema
			}
			return rows, err
		}
		if err := s.loadWorkRows(ctx, &result, retained, read, old, next, workMarkerRevisions{}, node, forMotion, nil, 0); err != nil {
			return WorkSnapshot{}, err
		}
	}
	prefetchProved := markerDelta.proved && clusterID != 0 && len(prefetchKeys) != 0
	if prefetchProved {
		var reused int
		exact, reused, err = s.loadStickyPrefetchedRows(&result, exact, markerDelta.snapshot, prefetchKeys, next, markers, tickTopology.actor)
		if err != nil {
			return WorkSnapshot{}, err
		}
		stats.MarkerPrefetchReused = reused
	}
	if compactSticky && tickTopology.compactGuardReuse {
		next.compactGuardBases = &compactGuardBases{actor: tickTopology.actor}
		var stopMarkers workMarkerRevisions
		if markerDelta.proved && clusterID != 0 && markerDelta.snapshot.ClusterID == clusterID {
			stopMarkers = markers
		}
		var stops *coldVelocityStopSample
		if w.coldStopProof && markerDelta.proved && clusterID != 0 {
			stops = &coldVelocityStopSample{cluster: clusterID, revision: markerDelta.snapshot.Revision}
		}
		exact, err = s.reuseCompactGuardBases(&result, exact, old, next, markerDelta.guardValues, stopMarkers, stats, stops)
		if stops != nil && len(stops.rows) != 0 {
			tickTopology.coldStops = stops
		}
		if err != nil {
			return WorkSnapshot{}, err
		}
		if stats.CompactGuardReuseAttempts != 0 {
			stats.CompactGuardReuseMissRows = len(exact) + len(dirty)
			if stats.CompactGuardReuseRows != 0 && stats.CompactGuardReuseMissRows == 0 {
				stats.CompactGuardReuseFullSamples++
			}
		}
	}
	// Former cold entries were trimmed from the successor layout. Only a
	// physical base and page read may supply their changed values.
	var physicalKeys []string
	if len(dirty) != 0 {
		exact = mergeStampedColdMisses(exact, dirty)
		physicalKeys = make([]string, len(dirty))
		for i, change := range dirty {
			physicalKeys[i] = s.motionPages.physicalRecordKey(s.recordKey(change.id))
		}
	}
	firstBatch := 0
	readExact := backend.GetMany
	var compact map[string]motionRecordValue
	if s.motionPages != nil {
		readExact = s.motionPages.raw.GetMany
	}
	if clusterID != 0 {
		readExact = func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
			return w.readStickyExact(ctx, identified, keys, revision)
		}
	}
	var coldBatches int
	if compactSticky && clusterID != 0 && old == nil && stickyBase == nil && tickTopology.standbyColdReads > 1 &&
		len(exact) > 2*authoritykv.MaxReadBatch {
		// No old base hints apply. Each earlier batch reads the full physical
		// rows and collects hints. The final batch still captures the controls.
		if _, supported := s.motionPages.raw.(compactBaseHintReader); supported {
			next.compactBases = &compactBaseHints{actor: tickTopology.actor}
		}
		exact, coldBatches, err = s.loadStandbyColdBatches(ctx, &result, exact, readExact, next, markers, node, tickTopology.standbyColdReads, stats)
		if err != nil {
			return WorkSnapshot{}, err
		}
	}
	if s.motionPages != nil {
		compact = make(map[string]motionRecordValue)
		readPhysical := readExact
		if clusterID != 0 {
			tickTopology.compactRead = readPhysical
			if backend, ok := s.motionPages.raw.(compactBaseHintReader); tickTopology.compactBaseHints && ok {
				var previous *compactBaseHints
				if old != nil {
					previous = old.compactBases
				}
				if stats.CompactGuardReuseFullSamples != 0 {
					// Preserve immutable per-key hints for the next
					// sample that needs an exact fallback.
					next.compactBases = previous
				} else {
					if next.compactBases == nil {
						next.compactBases = &compactBaseHints{actor: tickTopology.actor}
					}
					readPhysical = w.compactBaseRead(backend, readPhysical, revision, previous, next.compactBases, stats, physicalKeys...)
				}
				if len(dirty) == 0 && compactFusion.coversFirst(result.Indexed, exact) {
					firstBatch = len(compactFusion.ids)
					readPhysical, err = w.compactFusionRead(compactFusion, readPhysical, next.compactBases, stats)
					if err != nil {
						return WorkSnapshot{}, err
					}
				} else if len(compactFusion.ids) != 0 {
					stats.CompactReadFusionFallbacks++
				}
			}
		}
		var collect *compactGuardBases
		if next != nil {
			collect = next.compactGuardBases
		}
		readExact = func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
			return s.motionPages.readWorkRows(ctx, node, keys, compact, readPhysical, collect)
		}
	}
	usedFusion, err := fused.covers(s, result.Indexed, exact)
	if err != nil {
		return WorkSnapshot{}, err
	}
	if stats != nil {
		stats.FusionMiss = fused.revision != 0 && !usedFusion
	}
	if usedFusion {
		readExact = fused.readExact
		tickTopology.rememberFusedControls(fused.exact)
	} else {
		if stats != nil {
			readExact = stats.observeCanonical(readExact)
		}
		if tickTopology != nil && len(exact) != 0 {
			lastKey := s.recordKey(result.Indexed[exact[len(exact)-1]])
			readExact = tickTopology.captureFinalBatch(readExact, lastKey)
		} else if !prefetchProved && (trackMarkers || clusterID != 0) && markerDelta.proved {
			// With no exact rows needed, the marker proof already has both controls.
			if err := tickTopology.captureMarkerControls(markerDelta.snapshot.Exact, markerDelta.snapshot.Revision); err != nil {
				return WorkSnapshot{}, err
			}
		}
	}
	if err := s.loadWorkRows(ctx, &result, exact, readExact, nil, next, markers, node, forMotion, compact, firstBatch); err != nil {
		return WorkSnapshot{}, err
	}
	for _, change := range dirty {
		if result.Records[change.index].Revision < change.revision {
			return WorkSnapshot{}, ErrWorkIndexSchema
		}
	}
	if clusterID != 0 && tickTopology.reads.values == nil {
		rows, err := readExact(ctx, []string{s.memberKey(node), s.topologyKey()})
		if err != nil {
			return WorkSnapshot{}, err
		}
		if err := tickTopology.captureMarkerControls(rows, 0); err != nil {
			return WorkSnapshot{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return WorkSnapshot{}, err
	}
	if err := w.stickyLineage.err(); err != nil {
		return WorkSnapshot{}, err
	}
	if clusterID != 0 {
		tickTopology.stickyLineage = &w.stickyLineage
	}
	if coldBatches != 0 {
		live, _, err := s.prepareMotionFromRead(ctx, tickTopology.actor, tickTopology.reads.get)
		if err != nil {
			return WorkSnapshot{}, err
		}
		if live.Revision > result.Revision {
			return WorkSnapshot{}, ErrConflict
		}
		if err := ctx.Err(); err != nil {
			return WorkSnapshot{}, err
		}
		stats.StandbyColdParallelBatches = coldBatches
	}
	if stats != nil && next != nil && next.timerProofs {
		for _, i := range exact {
			stats.observeCanonicalSettledStationary(result.Records[i], tickTopology.actor)
		}
	}
	if next != nil {
		if next.shards != nil {
			stats.MarkerRosterColdSharded = true
			stats.MarkerRosterColdShardRowsCopied += next.shards.copied
			stats.MarkerRosterColdCachedRows, stats.MarkerRosterColdCachedBytes = next.shards.count, next.bytes
		}
		if layout != nil && next.shards.admitted == 0 {
			result.stampedCold, result.stampedIndexed = layout, &result.Indexed[0]
			result.scratchBorrow, result.scratchFence = scratch.borrow, markerDelta.scratchFence
			scratch.stampedCold = &stampedColdPlan{
				layout: layout, markers: markerDelta.rows, shards: next.shards, cell: tickTopology.scalarColdCell,
			}
		} else if scratch != nil && scratch.stampedColdEnabled {
			scratch.stampedCold = nil
		}
		w.publishCache(next)
		if compactSticky && tickTopology.compactGuardRebase && clusterID != 0 {
			tickTopology.compactGuardSample = compactGuardSample{index: w, cache: next}
		}
		if next.timerProofs {
			stats.TimerRowsCached = next.timerRows
		}
		if next.settledProofs {
			stats.SettledRowsCached = next.settledRows
		}
	}
	if markerBaseline != nil {
		if clusterID != 0 {
			publishWorkMarkers(&w.stickyMarkers, markerBaseline)
			if w.ackRosterStamp && next != nil {
				tickTopology.rosterAck = w.rosterWriteCursor(markerBaseline, next, rosterStamp, result.stampedCold)
			}
		} else {
			publishWorkMarkers(&w.eventMarkers, markerBaseline)
		}
	}
	if stats != nil && stats.stampedColdAckReused {
		w.rosterAckMetrics.coldLayoutReuse.Add(1)
		if stats.stampedColdDirtyReused {
			w.rosterAckMetrics.coldLayoutDirtyReuse.Add(1)
		}
	}
	if usedFusion {
		stats.FusionUsed = true
		if len(fused.reused) != 0 {
			for _, i := range exact {
				if _, found := fused.reused[s.recordKey(result.Indexed[i])]; found {
					stats.RevisionHintVerified++
				}
			}
		}
	}
	return result, nil
}

// reuseCachedWorkRows keeps canonical misses ordered and carries only rows
// individually accepted by the current marker and lifecycle proofs.
func (w *WorkIndex) reuseCachedWorkRows(result *WorkSnapshot, old, next *workCache, markers workMarkerRevisions,
	rosterStamped bool, tickTopology *WorkTickTopology, stats *WorkTickSampleStats,
) ([]int, []int) {
	exact := make([]int, 0, len(result.Indexed))
	var retained []int
	scalarCold := tickTopology != nil && tickTopology.scalarColdCell != "" && next != nil && next.clusterID != 0
	compatibleCache := old != nil && next != nil && old.rowCount() != 0 && old.rowLimit == next.rowLimit &&
		old.node == next.node && old.clusterID == next.clusterID && old.revision <= next.revision &&
		old.timerProofs == next.timerProofs && old.settledProofs == next.settledProofs && old.incarnation == next.incarnation
	// A marker Watch or delta proves the full ordered inventory just as a
	// roster stamp does. Each accepted row still needs the exact marker.
	shardReuse := compatibleCache && markers.roster != nil && old.shards != nil && next.shards != nil &&
		next.clusterID != 0 && next.incarnation != ""
	deferRows := compatibleCache && (rosterStamped || shardReuse)
	// A valid ID distribution can place the entire cache in one shard.
	var reusedShards [coldWorkShardCount]uint32
	reusedRows := 0
	for i, id := range result.Indexed {
		if old != nil {
			if entry, found := old.row(id); found {
				if !w.revisioned {
					retained = append(retained, i)
					continue
				}
				timed := len(entry.record.Timers) != 0
				settled := !timed && entry.record.Migration != nil
				if entry.marker == markers.at(i, id) &&
					(next.shards == nil || entry.record.Authority.Incarnation == next.incarnation) && (!timed || next.timerProofs) &&
					(!settled || next.settledProofs && entry.record.Authority.Incarnation == next.incarnation &&
						settledStationaryWorkRow(entry.record, next.node)) {
					if scalarCold && entry.record.Authority.Cell == tickTopology.scalarColdCell &&
						entry.record.Authority.Incarnation == tickTopology.actor.Incarnation && stableWorkRow(entry.record, next.node) {
						result.setColdRow(i, entry.record, old)
					} else {
						result.Records[i] = entry.clone()
					}
					if shardReuse {
						reusedShards[coldWorkShard(id)]++
					} else if deferRows {
						reusedRows++
					} else {
						next.remember(id, entry)
					}
					if timed {
						stats.TimerRowsReused++
					} else if settled {
						stats.SettledRowsReused++
					}
					continue
				}
			}
		}
		exact = append(exact, i)
	}
	if shardReuse {
		stats.MarkerRosterColdShardsShared, stats.MarkerRosterColdShardRowsCopied, next.bytes =
			next.shards.retain(old.shards, &reusedShards, result.Indexed, exact)
	} else if deferRows {
		if reusedRows == old.rowCount() && old.shards == nil && next.shards == nil {
			next.shareRows(old)
		} else {
			// Marker and cache snapshots publish independently. If some
			// entries failed this proof, retain only the rows outside exact.
			miss := 0
			for i, id := range result.Indexed {
				if miss < len(exact) && exact[miss] == i {
					miss++
					continue
				}
				entry, _ := old.row(id)
				next.remember(id, entry)
			}
		}
	}
	return exact, retained
}

func decodeWorkMarker(prefix string, value authoritykv.Value, revision int64) (eventWorkMarker, bool) {
	raw, found := strings.CutPrefix(value.Key, prefix)
	parsed, err := strconv.ParseUint(raw, 16, 64)
	id := foundation.EntityID(parsed)
	valid := found && err == nil && id != 0 && raw == idPart(id) &&
		value.Revision >= 1 && value.Revision <= revision && bytes.Equal(value.Data, workIndexV1)
	return eventWorkMarker{id: id, revision: value.Revision}, valid
}

type readWorkBatch func(context.Context, []string) ([]authoritykv.Value, error)

type workMarkerRevisions struct {
	roster []eventWorkMarker // A complete proof retains the exact order used to build Indexed.
	byID   map[foundation.EntityID]int64
}

func (m workMarkerRevisions) at(index int, id foundation.EntityID) int64 {
	if m.roster != nil {
		return m.roster[index].revision
	}
	return m.byID[id]
}

func (s *Store) loadWorkRows(ctx context.Context, result *WorkSnapshot, indices []int, read readWorkBatch, old, next *workCache,
	markers workMarkerRevisions, node foundation.NodeID, forMotion bool, compact map[string]motionRecordValue, firstBatch int,
) error {
	for len(indices) != 0 {
		n := min(len(indices), authoritykv.MaxReadBatch)
		if compact != nil {
			// Sorted entity IDs group page selectors. Reserve two slots for
			// the member and topology controls in the last batch.
			if firstBatch != 0 {
				n, firstBatch = firstBatch, 0
			} else {
				n = s.motionPages.workBatchSize(result.Indexed, indices)
			}
		}
		chunk := indices[:n]
		indices = indices[n:]
		var batch [authoritykv.MaxReadBatch]string
		keys := batch[:len(chunk)]
		for i, idx := range chunk {
			keys[i] = s.recordKey(result.Indexed[idx])
		}
		rows, err := readWorkRows(ctx, read, keys)
		if err != nil {
			return err
		}
		if err := s.admitWorkBatch(result, chunk, keys, rows, old, next, markers, node, forMotion, compact); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) admitWorkBatch(result *WorkSnapshot, chunk []int, keys []string, rows []authoritykv.Value, old, next *workCache,
	markers workMarkerRevisions, node foundation.NodeID, forMotion bool, compact map[string]motionRecordValue,
) error {
	cursor := 0
	for i, idx := range chunk {
		id := result.Indexed[idx]
		if cursor >= len(rows) || rows[cursor].Key != keys[i] {
			// A changed read proves all keys exist, including those
			// omitted because they still match a cached record.
			if old == nil {
				return ErrWorkIndexSchema
			}
			entry, _ := old.row(id)
			result.Records[idx] = entry.clone()
			next.remember(id, entry)
			continue
		}
		value := rows[cursor]
		cursor++
		physical, compactRow := compact[value.Key]
		record := physical.effective
		if !compactRow {
			var err error
			record, err = decodeRecord(value)
			if err != nil {
				return err
			}
		}
		if record.Authority.Entity != id || (old != nil && record.Revision <= old.revision) {
			return ErrWorkIndexSchema
		}
		record = s.admitWorkRecord(record, value, next, markers, idx, node, forMotion)
		if compactRow && record.tickBase != nil {
			record.tickBase.physicalBase = physical.base
			record.tickBase.compactPage = physical.page
		}
		delete(compact, value.Key)
		result.Records[idx] = record
	}
	if cursor != len(rows) {
		return ErrWorkIndexSchema
	}
	return nil
}

func (s *motionPageStore) workBatchSize(ids []foundation.EntityID, indices []int) int {
	pageKeys := 1
	if s.baseGuardPrefix != "" {
		pageKeys++
	}
	var previous uint64
	pages := 0
	for i, index := range indices {
		page := s.pageGroup(ids[index])
		if i == 0 || page != previous {
			pages++
		}
		if i+1+pages*pageKeys > authoritykv.MaxReadBatch-2 {
			return i
		}
		previous = page
	}
	return len(indices)
}

func (s *Store) admitWorkRecord(record Record, row authoritykv.Value, next *workCache,
	markers workMarkerRevisions, index int, node foundation.NodeID, forMotion bool,
) Record {
	if forMotion && !record.Deleted && record.Authority.Node == node && record.State.Velocity != (foundation.Vec2{}) {
		record = s.captureMotion(record, row.Key)
	}
	if next == nil || (next.shards != nil && record.Authority.Incarnation != next.incarnation) {
		return record
	}
	id := record.Authority.Entity
	if stableWorkRow(record, node) ||
		(next.timerProofs && stationaryTimerWorkRow(record, node)) ||
		(next.settledProofs && record.Authority.Incarnation == next.incarnation && settledStationaryWorkRow(record, node)) {
		marker := markers.at(index, id)
		if (markers.byID == nil && markers.roster == nil) || record.Revision <= marker {
			entry := cachedWorkRow{record: record, size: len(row.Data), marker: marker}
			if next.remember(id, entry) {
				return entry.clone()
			}
		}
	} else if next.trackHot && len(next.hot) <= maxFusedWorkHot {
		next.hot = append(next.hot, id)
	}
	return record
}

func readWorkRows(ctx context.Context, read readWorkBatch, keys []string) ([]authoritykv.Value, error) {
	rows, err := read(ctx, keys)
	if !errors.Is(err, authoritykv.ErrReadLimit) || len(keys) < 2 {
		return rows, err
	}
	mid := len(keys) / 2
	left, err := readWorkRows(ctx, read, keys[:mid])
	if err != nil {
		return nil, err
	}
	right, err := readWorkRows(ctx, read, keys[mid:])
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}
