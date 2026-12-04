package meshnode

import (
	"fmt"
	"io"
	"sync/atomic"

	"distributed_world_engine/internal/authority"
)

type workTickSampleMetrics struct {
	marker, canonical, local, fused                          durationHistogram
	markerRows, requests, requestedKeys, values              atomic.Uint64
	standbyColdParallelBatches                               atomic.Uint64
	timerRowsCached, timerRowsReused                         atomic.Uint64
	settledRowsCached, settledRowsReused                     atomic.Uint64
	canonicalSettledStationary                               atomic.Uint64
	topologyProof, topologyStore                             atomic.Uint64
	fusionAttempted, fusionUsed                              atomic.Uint64
	fusionLimited, fusionMiss                                atomic.Uint64
	revisionHintAttempts, revisionHintFallbacks              atomic.Uint64
	revisionHintCandidates, revisionHintVerified             atomic.Uint64
	markerDeltaAttempts, markerDeltaProofs                   atomic.Uint64
	markerDeltaFallbacks, markerDeltaRows                    atomic.Uint64
	fullMarkerRows                                           atomic.Uint64
	rosterStampAttempts, rosterStampProofs                   atomic.Uint64
	rosterStampMisses                                        atomic.Uint64
	watchFloorAttempts, watchFloorProofs, watchFloorRetained atomic.Uint64
	watchFloorAhead, watchFloorFallbacks                     atomic.Uint64
	rosterColdShardsShared, rosterColdShardRowsCopied        atomic.Uint64
	rosterColdCachedRows, rosterColdCachedBytes              atomic.Uint64
	stampedColdRowsReused                                    atomic.Uint64
	stampedColdScratchRowsReused                             atomic.Uint64
	stampedScopeReconciliations, stampedScopeExceptionRows   atomic.Uint64
	stampedScopeSuccessors, stampedScopeAcknowledgedRows     atomic.Uint64

	markerPrefetchAttempts, markerPrefetchRequested, markerPrefetchReused          atomic.Uint64
	compactBaseHintReads, compactBaseHintFallbacks, compactBaseHintReused          atomic.Uint64
	compactReadFusionAttempts, compactReadFusionUses, compactReadFusionFallbacks   atomic.Uint64
	compactReadFusionDuration                                                      durationHistogram
	compactGuardAttempts, compactGuardRows, compactGuardMissRows, compactGuardFull atomic.Uint64
	compactGuardRebasedRows                                                        atomic.Uint64
	compactGuardStoppedRows                                                        atomic.Uint64

	markerDepartureChecks, markerDeparturesProvedAbsent atomic.Uint64
	markerWatchAttempts, markerWatchProofs              atomic.Uint64
	markerWatchFallbacks, markerWatchEvents             atomic.Uint64
	markerWatchDeletes, markerWatchSnapshotSeeds        atomic.Uint64
}

func (m *workTickSampleMetrics) observeFusion(stats authority.WorkTickSampleStats) {
	if stats.FusionAttempted {
		m.fusionAttempted.Add(1)
		m.fused.observe(stats.FusionRead)
	}
	if stats.FusionUsed {
		m.fusionUsed.Add(1)
	}
	if stats.FusionLimited {
		m.fusionLimited.Add(1)
	}
	if stats.FusionMiss {
		m.fusionMiss.Add(1)
	}
	if stats.RevisionHintAttempted {
		m.revisionHintAttempts.Add(1)
		m.revisionHintCandidates.Add(uint64(stats.RevisionHintCandidates))
		m.revisionHintVerified.Add(uint64(stats.RevisionHintVerified))
	}
	if stats.RevisionHintFallback {
		m.revisionHintFallbacks.Add(1)
	}
}

func (m *workTickSampleMetrics) observe(stats authority.WorkTickSampleStats, topologyAttempted, topologyFromProof bool) {
	m.marker.observe(stats.MarkerRead)
	m.canonical.observe(stats.CanonicalRead)
	m.local.observe(stats.DecodeMerge)
	m.markerRows.Add(uint64(stats.MarkerRows))
	m.requests.Add(uint64(stats.CanonicalRequests))
	m.requestedKeys.Add(uint64(stats.CanonicalRequestedKeys))
	m.values.Add(uint64(stats.CanonicalValues))
	if stats.StandbyColdParallelBatches != 0 {
		m.standbyColdParallelBatches.Add(uint64(stats.StandbyColdParallelBatches))
	}
	if stats.CanonicalSettledStationaryRows != 0 {
		m.canonicalSettledStationary.Add(uint64(stats.CanonicalSettledStationaryRows))
	}
	if stats.TimerRowsCached != 0 {
		m.timerRowsCached.Add(uint64(stats.TimerRowsCached))
	}
	if stats.TimerRowsReused != 0 {
		m.timerRowsReused.Add(uint64(stats.TimerRowsReused))
	}
	if stats.SettledRowsCached != 0 {
		m.settledRowsCached.Add(uint64(stats.SettledRowsCached))
	}
	if stats.SettledRowsReused != 0 {
		m.settledRowsReused.Add(uint64(stats.SettledRowsReused))
	}
	m.markerDeltaAttempts.Add(uint64(stats.MarkerDeltaAttempts))
	m.markerDeltaProofs.Add(uint64(stats.MarkerDeltaProofs))
	m.markerDeltaFallbacks.Add(uint64(stats.MarkerDeltaFallbacks))
	m.markerDeltaRows.Add(uint64(stats.MarkerDeltaRows))
	m.fullMarkerRows.Add(uint64(stats.FullMarkerRows))
	if stats.MarkerRosterStampAttempts != 0 {
		m.rosterStampAttempts.Add(uint64(stats.MarkerRosterStampAttempts))
		m.rosterStampProofs.Add(uint64(stats.MarkerRosterStampProofs))
		m.rosterStampMisses.Add(uint64(stats.MarkerRosterStampMisses))
	}
	if stats.MarkerRosterColdSharded {
		m.rosterColdShardsShared.Add(uint64(stats.MarkerRosterColdShardsShared))
		m.rosterColdShardRowsCopied.Add(uint64(stats.MarkerRosterColdShardRowsCopied))
		m.rosterColdCachedRows.Store(uint64(stats.MarkerRosterColdCachedRows))
		m.rosterColdCachedBytes.Store(uint64(stats.MarkerRosterColdCachedBytes))
	}
	if stats.StampedColdRowsReused != 0 {
		m.stampedColdRowsReused.Add(uint64(stats.StampedColdRowsReused))
	}
	if stats.StampedColdScratchRowsReused != 0 {
		m.stampedColdScratchRowsReused.Add(uint64(stats.StampedColdScratchRowsReused))
	}
	if stats.MarkerWatchFloorAttempts != 0 {
		m.watchFloorAttempts.Add(uint64(stats.MarkerWatchFloorAttempts))
		m.watchFloorProofs.Add(uint64(stats.MarkerWatchFloorProofs))
		m.watchFloorRetained.Add(uint64(stats.MarkerWatchFloorRetained))
		m.watchFloorAhead.Add(uint64(stats.MarkerWatchFloorAhead))
		m.watchFloorFallbacks.Add(uint64(stats.MarkerWatchFloorFallbacks))
	}
	if stats.MarkerPrefetchAttempts != 0 {
		m.markerPrefetchAttempts.Add(uint64(stats.MarkerPrefetchAttempts))
		m.markerPrefetchRequested.Add(uint64(stats.MarkerPrefetchRequested))
		m.markerPrefetchReused.Add(uint64(stats.MarkerPrefetchReused))
	}
	if stats.CompactBaseHintReads != 0 {
		m.compactBaseHintReads.Add(uint64(stats.CompactBaseHintReads))
		m.compactBaseHintFallbacks.Add(uint64(stats.CompactBaseHintFallbacks))
		m.compactBaseHintReused.Add(uint64(stats.CompactBaseHintReused))
	}
	if stats.CompactGuardReuseAttempts != 0 {
		m.compactGuardAttempts.Add(uint64(stats.CompactGuardReuseAttempts))
		m.compactGuardRows.Add(uint64(stats.CompactGuardReuseRows))
		m.compactGuardMissRows.Add(uint64(stats.CompactGuardReuseMissRows))
		m.compactGuardFull.Add(uint64(stats.CompactGuardReuseFullSamples))
		if stats.CompactGuardReuseStoppedRows != 0 {
			m.compactGuardStoppedRows.Add(uint64(stats.CompactGuardReuseStoppedRows))
		}
		if stats.CompactGuardReuseRebasedRows != 0 {
			m.compactGuardRebasedRows.Add(uint64(stats.CompactGuardReuseRebasedRows))
		}
	}
	if stats.CompactReadFusionAttempts != 0 {
		m.compactReadFusionAttempts.Add(uint64(stats.CompactReadFusionAttempts))
		m.compactReadFusionUses.Add(uint64(stats.CompactReadFusionUses))
		m.compactReadFusionFallbacks.Add(uint64(stats.CompactReadFusionFallbacks))
		m.compactReadFusionDuration.observe(stats.CompactReadFusionRead)
	}
	if stats.MarkerWatchAttempts != 0 {
		m.markerWatchAttempts.Add(uint64(stats.MarkerWatchAttempts))
		m.markerWatchProofs.Add(uint64(stats.MarkerWatchProofs))
		m.markerWatchSnapshotSeeds.Add(uint64(stats.MarkerWatchSnapshotSeeds))
		m.markerWatchFallbacks.Add(uint64(stats.MarkerWatchFallbacks))
		m.markerWatchEvents.Add(uint64(stats.MarkerWatchEvents))
		m.markerWatchDeletes.Add(uint64(stats.MarkerWatchDeletes))
	}
	if stats.MarkerDepartureChecks > 0 {
		m.markerDepartureChecks.Add(uint64(stats.MarkerDepartureChecks))
		m.markerDeparturesProvedAbsent.Add(uint64(stats.MarkerDeparturesProvedAbsent))
	}
	if topologyAttempted {
		if topologyFromProof {
			m.topologyProof.Add(1)
		} else {
			m.topologyStore.Add(1)
		}
	}
}

func (m *workTickSampleMetrics) writeRosterStampMetrics(out io.Writer) {
	const mode = "dwe_world_work_roster_stamp_enabled"
	const outcomes = "dwe_world_work_tick_roster_stamp_total"
	io.WriteString(out, "# HELP "+mode+" Whether durable work roster stamps are admitted by the placement mode.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
	io.WriteString(out, "# HELP "+outcomes+" Exact roster stamp lookups, accepted proofs and misses.\n# TYPE "+outcomes+" counter\n")
	fmt.Fprintf(out, "%s{outcome=\"attempt\"} %d\n", outcomes, m.rosterStampAttempts.Load())
	fmt.Fprintf(out, "%s{outcome=\"proof\"} %d\n", outcomes, m.rosterStampProofs.Load())
	fmt.Fprintf(out, "%s{outcome=\"miss\"} %d\n", outcomes, m.rosterStampMisses.Load())
}

func (m *workTickSampleMetrics) writeRosterWatchFloorMetrics(out io.Writer) {
	const mode = "dwe_world_work_roster_watch_floor_enabled"
	const outcomes = "dwe_world_work_tick_roster_watch_floor_total"
	io.WriteString(out, "# HELP "+mode+" Whether marker watches can reuse the exact snapshot of a roster stamp miss.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
	io.WriteString(out, "# HELP "+outcomes+" Anchored marker watch attempts, outcomes and retained streams behind the published roster.\n# TYPE "+outcomes+" counter\n")
	fmt.Fprintf(out, "%s{outcome=\"attempt\"} %d\n", outcomes, m.watchFloorAttempts.Load())
	fmt.Fprintf(out, "%s{outcome=\"proof\"} %d\n", outcomes, m.watchFloorProofs.Load())
	fmt.Fprintf(out, "%s{outcome=\"retained_behind\"} %d\n", outcomes, m.watchFloorRetained.Load())
	fmt.Fprintf(out, "%s{outcome=\"ahead\"} %d\n", outcomes, m.watchFloorAhead.Load())
	fmt.Fprintf(out, "%s{outcome=\"fallback\"} %d\n", outcomes, m.watchFloorFallbacks.Load())
}

func (m *workTickSampleMetrics) writeRosterColdShardsMetrics(out io.Writer) {
	const mode = "dwe_world_work_roster_cold_shards_enabled"
	const items = "dwe_world_work_tick_roster_cold_shards_total"
	const entries = "dwe_world_work_roster_cold_cache_rows"
	const bytes = "dwe_world_work_roster_cold_cache_encoded_bytes"
	io.WriteString(out, "# HELP "+mode+" Whether this Worker can shard the proved stationary work cache.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
	io.WriteString(out, "# HELP "+items+" Shared buckets and copied rows in proved cold roster samples.\n# TYPE "+items+" counter\n")
	fmt.Fprintf(out, "%s{kind=\"shards_shared\"} %d\n", items, m.rosterColdShardsShared.Load())
	fmt.Fprintf(out, "%s{kind=\"rows_copied\"} %d\n", items, m.rosterColdShardRowsCopied.Load())
	fmt.Fprintf(out, "# HELP %s Cached rows in the latest sharded work sample.\n# TYPE %s gauge\n%s %d\n", entries, entries, entries, m.rosterColdCachedRows.Load())
	fmt.Fprintf(out, "# HELP %s Encoded length of cached rows in the latest sharded work sample.\n# TYPE %s gauge\n%s %d\n", bytes, bytes, bytes, m.rosterColdCachedBytes.Load())
}

func (m *workTickSampleMetrics) writeStampedColdReuse(out io.Writer) {
	const name = "dwe_world_work_tick_stamped_cold_rows_reused_total"
	fmt.Fprintf(out, "# HELP %s Stationary row slots reused by an identical freshly stamped Tick layout.\n# TYPE %s counter\n%s %d\n",
		name, name, name, m.stampedColdRowsReused.Load())
	const scratch = "dwe_world_work_tick_stamped_cold_scratch_rows_reused_total"
	fmt.Fprintf(out, "# HELP %s Stationary records reused from the previously published Tick scratch array.\n# TYPE %s counter\n%s %d\n",
		scratch, scratch, scratch, m.stampedColdScratchRowsReused.Load())
}

func (m *workTickSampleMetrics) writeStampedScopeReuse(out io.Writer) {
	const name = "dwe_world_work_tick_stamped_scope_total"
	fmt.Fprintf(out, "# HELP %s Reused projection membership passes and checked exception rows.\n# TYPE %s counter\n", name, name)
	fmt.Fprintf(out, "%s{kind=\"reconciled\"} %d\n", name, m.stampedScopeReconciliations.Load())
	fmt.Fprintf(out, "%s{kind=\"exception_rows\"} %d\n", name, m.stampedScopeExceptionRows.Load())
	fmt.Fprintf(out, "%s{kind=\"direct_successors\"} %d\n", name, m.stampedScopeSuccessors.Load())
	fmt.Fprintf(out, "%s{kind=\"acknowledged_rows\"} %d\n", name, m.stampedScopeAcknowledgedRows.Load())
}

func (m *workTickSampleMetrics) writeMetrics(out io.Writer) {
	const (
		durations      = "dwe_world_work_tick_sample_stage_duration_seconds"
		items          = "dwe_world_work_tick_sample_items_total"
		topology       = "dwe_world_work_tick_sample_topology_total"
		fusion         = "dwe_world_work_tick_fusion_total"
		hints          = "dwe_world_work_tick_revision_hint_total"
		markerDelta    = "dwe_world_work_tick_marker_delta_total"
		markerWatch    = "dwe_world_work_tick_marker_watch_total"
		markerPrefetch = "dwe_world_work_tick_marker_prefetch_total"
		compactHints   = "dwe_world_work_tick_compact_base_hint_total"
		compactFusion  = "dwe_world_work_tick_compact_read_fusion_total"
	)
	io.WriteString(out, "# HELP "+durations+" Store adapter and local processing time per revisioned work sample attempt. Canonical time sums the serial exact reads.\n# TYPE "+durations+" histogram\n")
	writeDurationHistogram(out, durations, "stage", "marker_range", &m.marker)
	writeDurationHistogram(out, durations, "stage", "canonical_read", &m.canonical)
	writeDurationHistogram(out, durations, "stage", "decode_merge", &m.local)
	writeDurationHistogram(out, durations, "stage", "fused_read", &m.fused)

	io.WriteString(out, "# HELP "+items+" Logical marker inventory rows and exact adapter request items, including controls fused into canonical batches.\n# TYPE "+items+" counter\n")
	fmt.Fprintf(out, "%s{kind=\"marker_rows\"} %d\n", items, m.markerRows.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_requests\"} %d\n", items, m.requests.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_requested_keys\"} %d\n", items, m.requestedKeys.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_values\"} %d\n", items, m.values.Load())
	fmt.Fprintf(out, "%s{kind=\"canonical_settled_stationary_rows\"} %d\n", items, m.canonicalSettledStationary.Load())
	if cached := m.timerRowsCached.Load(); cached != 0 {
		fmt.Fprintf(out, "%s{kind=\"timer_rows_cached\"} %d\n", items, cached)
		fmt.Fprintf(out, "%s{kind=\"timer_rows_reused\"} %d\n", items, m.timerRowsReused.Load())
	}
	if cached := m.settledRowsCached.Load(); cached != 0 {
		fmt.Fprintf(out, "%s{kind=\"settled_rows_cached\"} %d\n", items, cached)
		fmt.Fprintf(out, "%s{kind=\"settled_rows_reused\"} %d\n", items, m.settledRowsReused.Load())
	}

	io.WriteString(out, "# HELP "+topology+" Post-sample topology validation attempts by proof or separate store read.\n# TYPE "+topology+" counter\n")
	fmt.Fprintf(out, "%s{source=\"proof\"} %d\n", topology, m.topologyProof.Load())
	fmt.Fprintf(out, "%s{source=\"store\"} %d\n", topology, m.topologyStore.Load())

	used, limited, miss := m.fusionUsed.Load(), m.fusionLimited.Load(), m.fusionMiss.Load()
	io.WriteString(out, "# HELP "+fusion+" Mixed work reads attempted, used, limited by the backend, or missing required canonical rows.\n# TYPE "+fusion+" counter\n")
	fmt.Fprintf(out, "%s{outcome=\"attempted\"} %d\n", fusion, m.fusionAttempted.Load())
	fmt.Fprintf(out, "%s{outcome=\"used\"} %d\n", fusion, used)
	fmt.Fprintf(out, "%s{outcome=\"limited\"} %d\n", fusion, limited)
	fmt.Fprintf(out, "%s{outcome=\"miss\"} %d\n", fusion, miss)

	io.WriteString(out, "# HELP "+hints+" Revision-hinted requests and exact rows reused in accepted fused work snapshots.\n# TYPE "+hints+" counter\n")
	fmt.Fprintf(out, "%s{kind=\"attempted_reads\"} %d\n", hints, m.revisionHintAttempts.Load())
	fmt.Fprintf(out, "%s{kind=\"fallback_reads\"} %d\n", hints, m.revisionHintFallbacks.Load())
	fmt.Fprintf(out, "%s{kind=\"candidate_rows\"} %d\n", hints, m.revisionHintCandidates.Load())
	fmt.Fprintf(out, "%s{kind=\"verified_rows\"} %d\n", hints, m.revisionHintVerified.Load())

	io.WriteString(out, "# HELP "+markerDelta+" Work marker proof outcomes, prefix rows and exact departure checks.\n# TYPE "+markerDelta+" counter\n")
	fmt.Fprintf(out, "%s{kind=\"attempted_reads\"} %d\n", markerDelta, m.markerDeltaAttempts.Load())
	fmt.Fprintf(out, "%s{kind=\"proved_reads\"} %d\n", markerDelta, m.markerDeltaProofs.Load())
	fmt.Fprintf(out, "%s{kind=\"fallback_reads\"} %d\n", markerDelta, m.markerDeltaFallbacks.Load())
	fmt.Fprintf(out, "%s{kind=\"changed_rows\"} %d\n", markerDelta, m.markerDeltaRows.Load())
	fmt.Fprintf(out, "%s{kind=\"full_rows\"} %d\n", markerDelta, m.fullMarkerRows.Load())
	fmt.Fprintf(out, "%s{kind=\"departure_checks\"} %d\n", markerDelta, m.markerDepartureChecks.Load())
	fmt.Fprintf(out, "%s{kind=\"departures_proved_absent\"} %d\n", markerDelta, m.markerDeparturesProvedAbsent.Load())

	if attempted := m.markerPrefetchAttempts.Load(); attempted != 0 {
		io.WriteString(out, "# HELP "+markerPrefetch+" Bounded canonical prefetch attempted, requested, and reused under accepted marker proofs.\n# TYPE "+markerPrefetch+" counter\n")
		fmt.Fprintf(out, "%s{kind=%q} %d\n", markerPrefetch, "attempted_reads", attempted)
		fmt.Fprintf(out, "%s{kind=%q} %d\n", markerPrefetch, "requested_rows", m.markerPrefetchRequested.Load())
		fmt.Fprintf(out, "%s{kind=%q} %d\n", markerPrefetch, "reused_rows", m.markerPrefetchReused.Load())
	}
	if attempted := m.compactBaseHintReads.Load(); attempted != 0 {
		io.WriteString(out, "# HELP "+compactHints+" Compact physical base requests with revision hints.\n# TYPE "+compactHints+" counter\n")
		fmt.Fprintf(out, "%s{kind=%q} %d\n", compactHints, "attempted_reads", attempted)
		fmt.Fprintf(out, "%s{kind=%q} %d\n", compactHints, "fallback_reads", m.compactBaseHintFallbacks.Load())
		fmt.Fprintf(out, "%s{kind=%q} %d\n", compactHints, "reused_rows", m.compactBaseHintReused.Load())
	}
	if attempted := m.compactReadFusionAttempts.Load(); attempted != 0 {
		io.WriteString(out, "# HELP "+compactFusion+" Bounded compact marker and physical batch reads.\n# TYPE "+compactFusion+" counter\n")
		fmt.Fprintf(out, "%s{outcome=%q} %d\n", compactFusion, "attempted", attempted)
		fmt.Fprintf(out, "%s{outcome=%q} %d\n", compactFusion, "used", m.compactReadFusionUses.Load())
		fmt.Fprintf(out, "%s{outcome=%q} %d\n", compactFusion, "fallback", m.compactReadFusionFallbacks.Load())
		writeDurationHistogram(out, durations, "stage", "compact_fused_read", &m.compactReadFusionDuration)
	}
	if attempted := m.markerWatchAttempts.Load(); attempted != 0 {
		io.WriteString(out, "# HELP "+markerWatch+" Event marker Watch proof outcomes and applied changes.\n# TYPE "+markerWatch+" counter\n")
		fmt.Fprintf(out, "%s{kind=\"attempted_reads\"} %d\n", markerWatch, attempted)
		fmt.Fprintf(out, "%s{kind=\"proved_reads\"} %d\n", markerWatch, m.markerWatchProofs.Load())
		fmt.Fprintf(out, "%s{kind=\"snapshot_seeds\"} %d\n", markerWatch, m.markerWatchSnapshotSeeds.Load())
		fmt.Fprintf(out, "%s{kind=\"fallback_reads\"} %d\n", markerWatch, m.markerWatchFallbacks.Load())
		fmt.Fprintf(out, "%s{kind=\"events\"} %d\n", markerWatch, m.markerWatchEvents.Load())
		fmt.Fprintf(out, "%s{kind=\"deletes\"} %d\n", markerWatch, m.markerWatchDeletes.Load())
	}
}

func (m *workTickSampleMetrics) writeCompactGuardReuse(out io.Writer) {
	const name = "dwe_world_work_tick_compact_guard_reuse_total"
	io.WriteString(out, "# HELP "+name+" Compact samples and physical bases proved by current cohort guards.\n# TYPE "+name+" counter\n")
	fmt.Fprintf(out, "%s{kind=%q} %d\n", name, "attempted_reads", m.compactGuardAttempts.Load())
	fmt.Fprintf(out, "%s{kind=%q} %d\n", name, "reused_rows", m.compactGuardRows.Load())
	fmt.Fprintf(out, "%s{kind=%q} %d\n", name, "miss_rows", m.compactGuardMissRows.Load())
	fmt.Fprintf(out, "%s{kind=%q} %d\n", name, "full_samples", m.compactGuardFull.Load())
	fmt.Fprintf(out, "%s{kind=%q} %d\n", name, "stopped_rows", m.compactGuardStoppedRows.Load())
}

func (m *workTickSampleMetrics) writeCompactGuardRebase(out io.Writer) {
	const name = "dwe_world_work_tick_compact_guard_rebased_rows_total"
	io.WriteString(out, "# HELP "+name+" Cached physical bases inherited from a confirmed local write and proved again at the current guard.\n# TYPE "+name+" counter\n")
	fmt.Fprintf(out, "%s %d\n", name, m.compactGuardRebasedRows.Load())
}
