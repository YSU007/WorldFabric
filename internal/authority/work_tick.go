package authority

import (
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// WorkTickTopology holds the topology and member observed in the final
// canonical read of a revisioned work snapshot. A topology modification at or
// before the index revision proves that all of those reads used the same layout.
type WorkTickTopology struct {
	store             *Store
	actor             mesh.Identity
	reads             exactRead
	fuse              bool
	markerDelta       bool
	stickyMarkerDelta bool
	stickyLineage     *stickyWorkLineage
	compactRead       readWorkBatch
	hinted            *WorkIndex
	revision          int64

	stickyMarkerPrefetch bool
	compactBaseHints     bool
	compactReadFusion    bool
	compactGuardReuse    bool
	compactGuardRebase   bool
	standbyColdReads     int
	compactGuardSample   compactGuardSample
	coldStops            *coldVelocityStopSample
	rosterAck            *rosterWriteCursor
	scalarColdCell       foundation.CellID
}

// WorkTickSampleStats describes one revisioned work sample, including failed reads.
// Durations are measured at the store adapter boundary. Exact request items
// include the topology and member when the final canonical batch carries them.
// RevisionHintVerified counts only rows used by an accepted fused inventory.
// RevisionHintFallback identifies an unfiltered branch or a backend size limit.
type WorkTickSampleStats struct {
	MarkerAttempted                                                             bool
	MarkerRead                                                                  time.Duration
	CanonicalRead                                                               time.Duration
	DecodeMerge                                                                 time.Duration
	MarkerRows                                                                  int
	CanonicalRequests                                                           int
	CanonicalRequestedKeys                                                      int
	CanonicalValues                                                             int
	StandbyColdParallelBatches                                                  int
	TimerRowsCached                                                             int
	TimerRowsReused                                                             int
	SettledRowsCached                                                           int
	SettledRowsReused                                                           int
	FusionAttempted                                                             bool
	FusionUsed                                                                  bool
	FusionLimited                                                               bool
	FusionMiss                                                                  bool
	FusionRead                                                                  time.Duration
	RevisionHintCandidates                                                      int
	RevisionHintVerified                                                        int
	RevisionHintFallback                                                        bool
	RevisionHintAttempted                                                       bool
	FullMarkerRows                                                              int
	MarkerDeltaRows                                                             int
	MarkerDeltaAttempts                                                         int
	MarkerDeltaProofs                                                           int
	MarkerDeltaFallbacks                                                        int
	MarkerRosterStampAttempts, MarkerRosterStampProofs, MarkerRosterStampMisses int
	MarkerRosterColdShardsShared, MarkerRosterColdShardRowsCopied               int
	MarkerRosterColdCachedRows, MarkerRosterColdCachedBytes                     int
	MarkerRosterColdSharded                                                     bool
	StampedColdRowsReused                                                       int
	StampedColdScratchRowsReused                                                int
	stampedColdAckReused, stampedColdDirtyReused                                bool
	MarkerWatchFloorAttempts, MarkerWatchFloorProofs, MarkerWatchFloorRetained  int
	MarkerWatchFloorAhead, MarkerWatchFloorFallbacks                            int

	MarkerPrefetchAttempts  int
	MarkerPrefetchRequested int
	MarkerPrefetchReused    int

	CompactBaseHintReads     int
	CompactBaseHintFallbacks int
	CompactBaseHintReused    int

	CompactReadFusionAttempts  int
	CompactReadFusionUses      int
	CompactReadFusionFallbacks int
	CompactReadFusionRead      time.Duration

	CompactGuardReuseAttempts    int
	CompactGuardReuseRows        int
	CompactGuardReuseRebasedRows int
	CompactGuardReuseStoppedRows int
	CompactGuardReuseMissRows    int
	CompactGuardReuseFullSamples int

	MarkerDepartureChecks        int
	MarkerDeparturesProvedAbsent int
	MarkerWatchAttempts          int
	MarkerWatchProofs            int
	MarkerWatchSnapshotSeeds     int
	MarkerWatchFallbacks         int
	MarkerWatchEvents            int
	MarkerWatchDeletes           int

	// CanonicalSettledStationaryRows counts exact rows in V3 or V4 event
	// samples. It includes only the sampling actor's terminal records
	// with zero velocity and no remaining timers.
	CanonicalSettledStationaryRows int
}

func (s *WorkTickSampleStats) observeCanonicalSettledStationary(row Record, actor mesh.Identity) {
	if row.Authority.Incarnation == actor.Incarnation && settledStationaryWorkRow(row, actor.Node) {
		s.CanonicalSettledStationaryRows++
	}
}

func (s *WorkTickSampleStats) observeCanonical(read readWorkBatch) readWorkBatch {
	return func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
		start := time.Now()
		rows, err := read(ctx, keys)
		s.CanonicalRead += time.Since(start)
		s.CanonicalRequests++
		s.CanonicalRequestedKeys += len(keys)
		s.CanonicalValues += len(rows)
		return rows, err
	}
}

// ListForTick can include the topology and member without a separate backend
// read. A nil proof requires a current topology read after the work sample.
func (w *WorkIndex) ListForTick(ctx context.Context, actor mesh.Identity, forMotion bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForTick(ctx, actor, forMotion, false, false)
}

// ListForFusedTick can read today's work markers and the previous tick's
// hot record hints in one snapshot. The current markers still decide coverage.
func (w *WorkIndex) ListForFusedTick(ctx context.Context, actor mesh.Identity, forMotion bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForTick(ctx, actor, forMotion, forMotion, false)
}

// ListForFusedEventPoll reads current canonical rows and maintains hot
// predictions for the next sample without reusing motion write hints.
func (w *WorkIndex) ListForFusedEventPoll(ctx context.Context, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForTick(ctx, actor, false, true, false)
}

// ListForMarkerDeltaEventTick proves the complete owner inventory without
// fetching unchanged markers. Canonical rows retain their ordinary read path.
func (w *WorkIndex) ListForMarkerDeltaEventTick(ctx context.Context, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.sampleWorkTick(ctx, &WorkTickTopology{store: w.store, actor: actor, markerDelta: true}, false)
}

// ListForRevisionHintedFusedTick reuses acknowledged motion rows only
// after their exact revisions are proved in the current fused snapshot.
func (w *WorkIndex) ListForRevisionHintedFusedTick(ctx context.Context, actor mesh.Identity, forMotion bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForTick(ctx, actor, forMotion, forMotion, forMotion)
}

// ListForStickyMotionMarkerDelta proves a complete index from one identified
// cluster. Legacy layouts retain fused sampling for fitting cohorts. Compact
// layouts use an identified delta whenever a complete baseline exists.
func (w *WorkIndex) ListForStickyMotionMarkerDelta(ctx context.Context, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.ListForStickyMotionMarkerDeltaWithPrefetch(ctx, actor, false)
}

// ListForStickyMotionMarkerDeltaWithPrefetch can reuse eligible canonical
// rows read at the same identified revision as the accepted marker proof.
func (w *WorkIndex) ListForStickyMotionMarkerDeltaWithPrefetch(ctx context.Context, actor mesh.Identity,
	prefetch bool,
) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	if w.store.motionPages != nil {
		if !w.revisioned || w.timerRevisioned || prefetch {
			return WorkSnapshot{}, nil, WorkTickSampleStats{}, ErrWorkIndexBackend
		}
		return w.sampleWorkTick(ctx, &WorkTickTopology{store: w.store, actor: actor, stickyMarkerDelta: true}, true)
	}
	return w.sampleWorkTick(ctx, &WorkTickTopology{store: w.store, actor: actor, fuse: true, hinted: w,
		stickyMarkerDelta: true, stickyMarkerPrefetch: prefetch}, true)
}

// ListForCompactMotionBaseHints uses the compact work marker contract and
// optionally proves unchanged physical bases at each current page read.
func (w *WorkIndex) ListForCompactMotionBaseHints(ctx context.Context, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForCompactMotion(ctx, actor, false)
}

// ListForCompactMotionGuardReuse proves cached bases with current cohort
// guards and obtains fresh pages, markers and controls in the same read.
func (w *WorkIndex) ListForCompactMotionGuardReuse(ctx context.Context, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForCompactMotionGuardReuse(ctx, actor, false, "", nil, 0)
}

// ListForCompactMotionGuardReuseWithRebase also admits the resulting motion
// writer to refresh its sampled base cache after a confirmed mixed commit.
func (w *WorkIndex) ListForCompactMotionGuardReuseWithRebase(ctx context.Context, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForCompactMotionGuardReuse(ctx, actor, true, "", nil, 0)
}

// ListForStandbyColdMotionTick admits parallel exact reads only on a configured
// successor's first cold guarded inventory. The final control read stays ordered.
func (w *WorkIndex) ListForStandbyColdMotionTick(ctx context.Context, actor mesh.Identity, parallelism int) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	if parallelism < 2 || parallelism > 4 || w.store.motionPages == nil || !w.store.motionPages.wireV2 ||
		w.store.stickyStandby == nil || !slices.ContainsFunc(w.store.stickyStandby.Standbys, func(standby mesh.Standby) bool {
		return standby.Node == actor.Node
	}) {
		return WorkSnapshot{}, nil, WorkTickSampleStats{}, ErrWorkIndexBackend
	}
	return w.listForCompactMotionGuardReuse(ctx, actor, true, "", nil, parallelism)
}

// ListForCompactMotionWorkerTick can omit component bytes from stationary
// rows owned by this exact member. Such rows have no timers or migration and
// cannot enter a write job. Use WorkSnapshot.PublicViewAt for projection.
func (w *WorkIndex) ListForCompactMotionWorkerTick(ctx context.Context, member mesh.Member, rebase bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.ListForCompactMotionWorkerTickInto(ctx, member, rebase, nil)
}

// ListForCompactMotionWorkerTickInto can borrow the Tick's record backing
// array until Reset or another sample uses the scratch. The caller must finish
// all jobs and projection readers before Reset, even on an error path. A nil
// scratch retains the independently owned snapshot behavior.
func (w *WorkIndex) ListForCompactMotionWorkerTickInto(ctx context.Context, member mesh.Member, rebase bool,
	scratch *WorkTickScratch,
) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	hadRetained := scratch != nil && scratch.retainedCold != nil
	if w.store.motionPages == nil || !w.store.motionPages.wireV2 || !validName(string(member.Cell)) || !validIdentity(memberIdentity(member)) {
		if hadRetained {
			scratch.Reset()
		}
		return WorkSnapshot{}, nil, WorkTickSampleStats{}, ErrWorkIndexBackend
	}
	work, proof, stats, err := w.listForCompactMotionGuardReuse(ctx, memberIdentity(member), rebase, member.Cell, scratch, 0)
	if hadRetained && err != nil {
		scratch.Reset()
	}
	return work, proof, stats, err
}

func (w *WorkIndex) listForCompactMotionGuardReuse(ctx context.Context, actor mesh.Identity, rebase bool, scalarColdCell foundation.CellID,
	scratch *WorkTickScratch, standbyColdReads int,
) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	if w.store.motionPages == nil || w.store.motionPages.baseGuardPrefix == "" || !w.revisioned || w.timerRevisioned {
		return WorkSnapshot{}, nil, WorkTickSampleStats{}, ErrWorkIndexBackend
	}
	return w.sampleWorkTickInto(ctx, &WorkTickTopology{store: w.store, actor: actor,
		stickyMarkerDelta: true, compactBaseHints: true, compactGuardReuse: true, compactGuardRebase: rebase,
		scalarColdCell: scalarColdCell, standbyColdReads: standbyColdReads}, true, scratch)
}

// ListForCompactMotionReadFusion combines the marker proof and the first
// physical work batch when a complete same-cluster baseline is available.
func (w *WorkIndex) ListForCompactMotionReadFusion(ctx context.Context, actor mesh.Identity) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.listForCompactMotion(ctx, actor, true)
}

func (w *WorkIndex) listForCompactMotion(ctx context.Context, actor mesh.Identity, fuse bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	if w.store.motionPages == nil || !w.revisioned || w.timerRevisioned {
		return WorkSnapshot{}, nil, WorkTickSampleStats{}, ErrWorkIndexBackend
	}
	return w.sampleWorkTick(ctx, &WorkTickTopology{store: w.store, actor: actor,
		stickyMarkerDelta: true, compactBaseHints: true, compactReadFusion: fuse}, true)
}

func (w *WorkIndex) listForTick(ctx context.Context, actor mesh.Identity, forMotion, fuse, hinted bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	tickTopology := &WorkTickTopology{store: w.store, actor: actor, fuse: fuse}
	if hinted {
		tickTopology.hinted = w
	}
	return w.sampleWorkTick(ctx, tickTopology, forMotion)
}

func (w *WorkIndex) sampleWorkTick(ctx context.Context, tickTopology *WorkTickTopology, forMotion bool) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	return w.sampleWorkTickInto(ctx, tickTopology, forMotion, nil)
}

func (w *WorkIndex) sampleWorkTickInto(ctx context.Context, tickTopology *WorkTickTopology, forMotion bool,
	scratch *WorkTickScratch,
) (WorkSnapshot, *WorkTickTopology, WorkTickSampleStats, error) {
	var stats WorkTickSampleStats
	if !w.revisioned {
		snapshot, err := w.List(ctx, tickTopology.actor.Node, forMotion)
		return snapshot, nil, stats, err
	}
	snapshot, err := w.list(ctx, tickTopology.actor.Node, forMotion, tickTopology, &stats, scratch)
	if err != nil {
		return snapshot, nil, stats, err
	}
	if tickTopology.markerDelta && tickTopology.reads.values == nil {
		// A full fallback or a wide final canonical batch may not have
		// carried both controls. Read them after the entire sample.
		backend := w.store.kv.(authoritykv.ScopedStore) // w.list already checked this.
		rows, err := backend.GetMany(ctx, []string{w.store.memberKey(tickTopology.actor.Node), w.store.topologyKey()})
		if err != nil {
			return WorkSnapshot{}, nil, stats, err
		}
		if err := tickTopology.captureMarkerControls(rows, 0); err != nil {
			return WorkSnapshot{}, nil, stats, err
		}
	}
	if tickTopology.reads.values == nil {
		return snapshot, nil, stats, nil
	}
	tickTopology.revision = snapshot.Revision
	return snapshot, tickTopology, stats, nil
}

// Topology decodes the captured values without another backend read.
func (p *WorkTickTopology) Topology(ctx context.Context, withMotion bool) (TopologyState, *MotionWriter, error) {
	if p.stickyLineage != nil {
		if err := p.stickyLineage.err(); err != nil {
			return TopologyState{}, nil, err
		}
	}
	if withMotion {
		topology, writer, err := p.store.prepareMotionFromRead(ctx, p.actor, p.reads.get)
		if err == nil {
			writer.compactGuardSample = p.compactGuardSample
			writer.rosterAck = p.rosterAck
			if p.coldStops != nil && p.rosterAck != nil {
				if _, scoped := p.store.motionPages.revisions.(authoritykv.ClusterRevisionStore); scoped {
					writer.coldStops = p.coldStops.forWriter()
				}
			}
			if p.hinted != nil {
				writer.hinted = p.hinted
				writer.hintFloor = p.revision
			}
			if p.compactRead != nil {
				writer.compactRead, writer.compactLineage = p.compactRead, p.stickyLineage
			}
		}
		return topology, writer, err
	}
	if p.markerDelta || p.stickyLineage != nil {
		if _, _, err := p.store.readCurrentMember(ctx, p.reads.get, p.actor); err != nil {
			return TopologyState{}, nil, err
		}
	}
	topology, err := p.store.readTopology(ctx, p.reads.get)
	if err == nil && topology.revision == 0 {
		err = ErrNotFound
	}
	return topology.state(), nil, err
}

func (p *WorkTickTopology) captureMarkerControls(rows []authoritykv.Value, revision int64) error {
	memberKey := p.store.memberKey(p.actor.Node)
	topologyKey := p.store.topologyKey()
	values := map[string]authoritykv.Value{memberKey: {}, topologyKey: {}}
	for _, value := range rows {
		old, expected := values[value.Key]
		if !expected || old.Revision != 0 || value.Revision <= 0 || (revision > 0 && value.Revision > revision) {
			return ErrWorkIndexSchema
		}
		values[value.Key] = value
	}
	p.reads.values = values
	return nil
}

func (p *WorkTickTopology) captureFinalBatch(read readWorkBatch, lastKey string) readWorkBatch {
	memberKey := p.store.memberKey(p.actor.Node)
	topologyKey := p.store.topologyKey()
	oversized := false
	return func(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
		// The last key also identifies the final request after bisection.
		if keys[len(keys)-1] != lastKey || oversized || len(keys)+2 > authoritykv.MaxReadBatch {
			return read(ctx, keys)
		}
		request := make([]string, len(keys), len(keys)+2)
		copy(request, keys)
		request = append(request, memberKey, topologyKey)
		rows, err := read(ctx, request)
		if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) {
			// Use the existing canonical read and bisection path. The
			// caller must read current fences after it finishes.
			oversized = true
			return read(ctx, keys)
		}
		if err != nil {
			return nil, err
		}
		p.reads.values = map[string]authoritykv.Value{memberKey: {}, topologyKey: {}}
		for _, key := range [...]string{topologyKey, memberKey} {
			if len(rows) != 0 && rows[len(rows)-1].Key == key {
				p.reads.values[key] = rows[len(rows)-1]
				rows = rows[:len(rows)-1]
			}
		}
		return rows, nil
	}
}
