package meshnode

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"distributed_world_engine/internal/authority"
)

var workerMetricLabelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// WriteMetrics exports bounded diagnostic observations without reading etcd
// or disturbing the rate sampler used by the load balancer.
func (n *Node) WriteMetrics(out io.Writer) {
	c := &n.load
	motion, events, coalesced := c.cadenceSnapshot()
	if n.chunkCache != nil {
		n.chunkCache.writeMetrics(out)
	}
	if supplier := n.supplierLeases.Load(); supplier != nil {
		fmt.Fprintf(out, "# HELP dwe_world_supplier_replica_leases Number of live supplier-side replica leases.\n# TYPE dwe_world_supplier_replica_leases gauge\ndwe_world_supplier_replica_leases %d\n", supplier.liveCount(n.topology.Load()))
	}
	if observed := n.observed.Load(); observed != nil {
		regions, refs := observed.Counts()
		fmt.Fprintf(out, "# HELP dwe_world_retained_regions Number of locally shared remote region cursors.\n# TYPE dwe_world_retained_regions gauge\ndwe_world_retained_regions %d\n", regions)
		fmt.Fprintf(out, "# HELP dwe_world_retained_observer_refs Number of committed observer-to-region references.\n# TYPE dwe_world_retained_observer_refs gauge\ndwe_world_retained_observer_refs %d\n", refs)
	}
	real, pending, active := int(c.localReal.Load()), 0, 0
	if cost := c.entities.Load(); cost != nil {
		real, pending, active = cost.Real, cost.Pending, cost.Active
	}
	label := workerMetricLabelEscaper.Replace
	fmt.Fprintf(out, "# HELP dwe_world_worker_info Identity of the Worker exporting the metrics.\n# TYPE dwe_world_worker_info gauge\ndwe_world_worker_info{world=\"%s\",space=\"%s\",node=\"%s\",cell=\"%s\",incarnation=\"%s\"} 1\n",
		label(string(n.config.World)), label(string(n.config.Space)), label(string(n.member.Node)), label(string(n.member.Cell)), label(n.member.Incarnation))
	fmt.Fprintf(out, "# HELP dwe_world_ticks_total Number of worker tick attempts.\n# TYPE dwe_world_ticks_total counter\ndwe_world_ticks_total %d\n", motion.attempts)
	fmt.Fprintf(out, "# HELP dwe_world_tick_failures_total Number of worker ticks returning a failure.\n# TYPE dwe_world_tick_failures_total counter\ndwe_world_tick_failures_total %d\n", motion.failures)
	if n.config.WorkerTickCatchup {
		fmt.Fprintf(out, "# HELP dwe_world_tick_catchup_max_retained Maximum aged Tick deadlines retained beside the latest due slot.\n# TYPE dwe_world_tick_catchup_max_retained gauge\ndwe_world_tick_catchup_max_retained %d\n", maxWorkerTickCatchupRetained)
		const deadlines = "dwe_world_tick_catchup_deadlines_total"
		fmt.Fprintf(out, "# HELP %[1]s Retained overdue dispatches and dropped oldest Tick deadlines.\n# TYPE %[1]s counter\n%[1]s{outcome=\"retained\"} %[2]d\n%[1]s{outcome=\"skipped\"} %[3]d\n",
			deadlines, c.tickCatchupRetained.Load(), c.tickCatchupSkipped.Load())
	}
	if n.config.HybridCoalesceDue {
		fmt.Fprintf(out, "# HELP dwe_world_hybrid_coalesced_passes_total Number of admitted Hybrid passes serving both deadlines.\n# TYPE dwe_world_hybrid_coalesced_passes_total counter\ndwe_world_hybrid_coalesced_passes_total %d\n",
			coalesced)
	}
	timing := n.cadence()
	const configuredCadence = "dwe_world_configured_cadence_seconds"
	fmt.Fprintf(out, "# HELP %[1]s Configured dispatch interval of this Cell.\n# TYPE %[1]s gauge\n%[1]s{lane=\"tick\"} %[2]g\n",
		configuredCadence, timing.TickInterval.Seconds())
	if timing.HybridEventInterval != 0 {
		fmt.Fprintf(out, "%s{lane=\"event_poll\"} %g\n", configuredCadence, timing.HybridEventInterval.Seconds())
		fmt.Fprintf(out, "# HELP dwe_world_event_polls_total Number of admitted event lane attempts with independent Hybrid cadence.\n# TYPE dwe_world_event_polls_total counter\ndwe_world_event_polls_total %d\n",
			events.attempts)
		fmt.Fprintf(out, "# HELP dwe_world_event_poll_failures_total Number of failed event lane attempts with independent Hybrid cadence.\n# TYPE dwe_world_event_poll_failures_total counter\ndwe_world_event_poll_failures_total %d\n",
			events.failures)
		fmt.Fprintf(out, "# HELP dwe_world_latest_event_poll_seconds Wall time of the latest independent event poll in seconds.\n# TYPE dwe_world_latest_event_poll_seconds gauge\ndwe_world_latest_event_poll_seconds %g\n",
			time.Duration(c.eventPoll.length.Load()).Seconds())
		fmt.Fprintf(out, "# HELP dwe_world_latest_event_poll_lag_seconds Scheduling lag of the latest independent event poll in seconds.\n# TYPE dwe_world_latest_event_poll_lag_seconds gauge\ndwe_world_latest_event_poll_lag_seconds %g\n",
			time.Duration(c.eventPoll.lag.Load()).Seconds())
	}
	if n.store != nil {
		fmt.Fprintf(out, "# HELP dwe_world_durable_tick_job_parallelism Maximum concurrent slow jobs in a durable tick.\n# TYPE dwe_world_durable_tick_job_parallelism gauge\ndwe_world_durable_tick_job_parallelism %d\n", n.durableTickParallelism())
		fmt.Fprintf(out, "# HELP dwe_world_durable_motion_batch_size Maximum entities per durable same-cell motion batch.\n# TYPE dwe_world_durable_motion_batch_size gauge\ndwe_world_durable_motion_batch_size %d\n", n.config.MotionBatchSize())
		c.writeMotionLockWaitMetrics(out)
		if n.config.StickyMotionPrelockRead {
			c.writeMotionPrelockMetrics(out)
		}
		c.motionBatches.writeMetrics(out)
		if n.config.StickyMotionPageGuards {
			c.motionBatches.writePageGuardMetrics(out)
			if n.config.StickyMotionGuardedStopBatch || n.config.StickyMotionGuardedVelocityPrecheck || n.config.StickyMotionGuardedOverlayPrune {
				c.motionBatches.writePageGuardOptMetrics(out, n.config.StickyMotionGuardedStopBatch,
					n.config.StickyMotionGuardedVelocityPrecheck, n.config.StickyMotionGuardedVelocityPlanReuse,
					n.config.StickyMotionGuardedOverlayPrune)
			}
			fmt.Fprintf(out, "# HELP dwe_world_motion_page_guard_candidate_limit Maximum candidate rows per guarded Tick batch.\n# TYPE dwe_world_motion_page_guard_candidate_limit gauge\ndwe_world_motion_page_guard_candidate_limit %d\n", n.motionPageGuardCandidateLimit())
		}
		if n.config.StickyMotionPageWireV2 {
			io.WriteString(out, "# HELP dwe_world_motion_page_wire_version Admitted motion page wire format.\n# TYPE dwe_world_motion_page_wire_version gauge\ndwe_world_motion_page_wire_version{version=\"2\"} 1\n")
		}
		if n.config.StickyMotionWidePages {
			fmt.Fprintf(out, "# HELP dwe_world_motion_page_width Entity IDs per physical guarded motion page.\n# TYPE dwe_world_motion_page_width gauge\ndwe_world_motion_page_width %d\n", authority.WideMotionPageWidth)
		}
		if n.config.StickyMotionRosterStamp {
			c.workTickSample.writeRosterStampMetrics(out)
		}
		if n.config.StickyMotionCompactVelocityReceipts {
			const mode = "dwe_world_motion_compact_velocity_receipts_enabled"
			io.WriteString(out, "# HELP "+mode+" Whether this Worker uses compact guarded velocity receipts.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
		}
		if n.config.StickyMotionLosslessPages {
			writeLosslessMotionPageMetrics(out, n.store.LosslessMotionPageMetrics())
		}
		if n.config.StickyMotionShardedColdRoster {
			c.workTickSample.writeRosterColdShardsMetrics(out)
		}
		if n.config.StickyMotionStampedColdReuse {
			c.workTickSample.writeStampedColdReuse(out)
		}
		if n.config.StickyMotionStampedScopeReuse {
			c.workTickSample.writeStampedScopeReuse(out)
		}
		if n.config.StickyMotionColdGuardRebase {
			const mode = "dwe_world_motion_cold_guard_rebase_enabled"
			io.WriteString(out, "# HELP "+mode+" Whether this Worker can rebase cached bases after confirmed cold velocity writes.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
		}
		if n.config.StickyMotionColdStopProof {
			const mode = "dwe_world_motion_cold_stop_proof_enabled"
			io.WriteString(out, "# HELP "+mode+" Whether this Worker can use confirmed Stop witnesses for cold velocity CAS.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
		}
		if n.config.StickyMotionAckRosterStamp && n.workIndex != nil {
			const mode = "dwe_world_work_roster_ack_enabled"
			const outcomes = "dwe_world_work_tick_roster_ack_total"
			io.WriteString(out, "# HELP "+mode+" Whether this Worker can advance the roster from confirmed guarded writes.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
			io.WriteString(out, "# HELP "+outcomes+" Guarded roster acknowledgement attempts and publication outcomes.\n# TYPE "+outcomes+" counter\n")
			counts := n.workIndex.RosterAckMetrics()
			for _, outcome := range slices.Sorted(maps.Keys(counts)) {
				fmt.Fprintf(out, "%s{outcome=\"%s\"} %d\n", outcomes, outcome, counts[outcome])
			}
		}
		if n.config.StickyMotionRosterWatchFloor {
			c.workTickSample.writeRosterWatchFloorMetrics(out)
		}
		c.motionVelocity.writeMetrics(out, n.config.DurableMotionAckVelocity)
		if n.tickVelocity != nil {
			n.tickVelocity.writeMetrics(out)
			if n.config.StickyMotionColdVelocityBatch {
				n.tickVelocity.writeColdMetrics(out)
			}
			if n.config.StickyMotionFuseColdVelocity {
				q := n.tickVelocity
				const mode = "dwe_world_motion_cold_fusion_enabled"
				io.WriteString(out, "# HELP "+mode+" Whether this Worker can fuse a single guarded movement and cold cohort.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
				const name = "dwe_world_motion_cold_fusion_total"
				fmt.Fprintf(out, "# HELP %s Guarded combined motion and cold input results.\n# TYPE %s counter\n", name, name)
				fmt.Fprintf(out, "%s{outcome=\"attempted\"} %d\n", name, q.fusedAttempted.Load())
				fmt.Fprintf(out, "%s{outcome=\"committed\"} %d\n", name, q.fusedCommitted.Load())
				fmt.Fprintf(out, "%s{outcome=\"fallback\"} %d\n", name, q.fusedFallback.Load())
				fmt.Fprintf(out, "%s{outcome=\"unknown\"} %d\n", name, q.fusedUnknown.Load())
			}
		}
	}
	if n.boundaryGhosts != nil {
		n.boundaryGhosts.writeMetrics(out)
	}
	if n.leaderReadStore != nil {
		active := 0
		if n.leaderReadStore.LeaderReadHintActive() {
			active = 1
		}
		fmt.Fprintf(out, "# HELP dwe_world_etcd_leader_read_hint_active Whether an opted-in Worker has a current etcd leader read hint.\n# TYPE dwe_world_etcd_leader_read_hint_active gauge\ndwe_world_etcd_leader_read_hint_active %d\n", active)
	}
	if n.leaderReadStore != nil && n.config.EtcdLeaderWritePreference {
		fmt.Fprint(out, "# HELP dwe_world_etcd_leader_write_preference_enabled Whether the Worker opted into etcd leader write preference.\n# TYPE dwe_world_etcd_leader_write_preference_enabled gauge\ndwe_world_etcd_leader_write_preference_enabled 1\n")
		active := 0
		if n.leaderReadStore.LeaderWriteHintActive() {
			active = 1
		}
		fmt.Fprintf(out, "# HELP dwe_world_etcd_leader_write_hint_active Whether an opted-in Worker has a current etcd leader write hint.\n# TYPE dwe_world_etcd_leader_write_hint_active gauge\ndwe_world_etcd_leader_write_hint_active %d\n", active)
		fmt.Fprintf(out, "# HELP dwe_world_etcd_leader_preferred_write_acks_total Successful write transactions acknowledged on the first attempt using the etcd leader hint.\n# TYPE dwe_world_etcd_leader_preferred_write_acks_total counter\ndwe_world_etcd_leader_preferred_write_acks_total %d\n", n.leaderReadStore.LeaderPreferredWriteAcks())
	}
	if n.nativeKVStore != nil {
		exactReads, writes := n.nativeKVStore.NativeKVRequests()
		fmt.Fprint(out, "# HELP dwe_world_etcd_native_kv_enabled Whether the Worker uses native etcd KV RPCs for exact reads and write transactions.\n# TYPE dwe_world_etcd_native_kv_enabled gauge\ndwe_world_etcd_native_kv_enabled 1\n")
		fmt.Fprintf(out, "# HELP dwe_world_etcd_native_kv_requests_total Transactions dispatched to the native etcd KV stub.\n# TYPE dwe_world_etcd_native_kv_requests_total counter\ndwe_world_etcd_native_kv_requests_total{operation=\"exact_read\"} %d\ndwe_world_etcd_native_kv_requests_total{operation=\"write\"} %d\n", exactReads, writes)
	}
	c.writeReplicaSelectionMetrics(out)
	if n.config.ReplicaQueryParallelism > 1 {
		fmt.Fprintf(out, "# HELP dwe_world_replica_query_parallelism Maximum concurrent Cell pulls within a stateless replica query.\n# TYPE dwe_world_replica_query_parallelism gauge\ndwe_world_replica_query_parallelism %d\n", n.config.ReplicaQueryParallelism)
	}
	if n.config.StandbyColdReadParallelism > 1 && n.configuredStandby() {
		fmt.Fprintf(out, "# HELP dwe_world_standby_cold_read_parallelism Maximum exact batch concurrency for a cold standby inventory.\n# TYPE dwe_world_standby_cold_read_parallelism gauge\ndwe_world_standby_cold_read_parallelism %d\n", n.config.StandbyColdReadParallelism)
		fmt.Fprintf(out, "# HELP dwe_world_standby_cold_parallel_batches_total Exact prefix batches assembled in a proved cold standby inventory.\n# TYPE dwe_world_standby_cold_parallel_batches_total counter\ndwe_world_standby_cold_parallel_batches_total %d\n", c.workTickSample.standbyColdParallelBatches.Load())
	}
	if n.config.StandbyFailureProbeGrace != 0 {
		fmt.Fprintf(out, "# HELP dwe_world_standby_failure_probe_grace_seconds Minimum continuous transport failure interval before proposing early standby activation.\n# TYPE dwe_world_standby_failure_probe_grace_seconds gauge\ndwe_world_standby_failure_probe_grace_seconds %g\n", n.config.StandbyFailureProbeGrace.Seconds())
		fmt.Fprintf(out, "# HELP dwe_world_standby_early_fence_total Confirmed early fences by this standby Worker.\n# TYPE dwe_world_standby_early_fence_total counter\ndwe_world_standby_early_fence_total %d\n", c.standbyEarlyFences.Load())
	}
	c.writeTickStageMetrics(out)
	if n.config.RevisionedWorkIndex {
		c.workTickSample.writeMetrics(out)
		if n.config.StickyMotionGuardReuse {
			c.workTickSample.writeCompactGuardReuse(out)
		}
		if n.config.StickyMotionGuardReuseRebase {
			c.workTickSample.writeCompactGuardRebase(out)
		}
	}
	if n.config.EventDeadlineWorkIndex {
		c.deadlineIndex.writeMetrics(out)
	}
	if n.config.DurableEventTimerTargetFinalize {
		c.timerTargetFinalize.writeMetrics(out)
	}
	if n.config.DurableEventTimerTopologyHint {
		c.timerTopologyHint.writeMetrics(out)
	}
	if n.config.EventDeadlinePagedProjection {
		c.eventProjection.writeMetrics(out)
	}
	if n.config.DurableHandoffBatch {
		c.writeHandoffBatchStageMetrics(out)
	}
	if n.config.EventAnchoredPlans {
		fmt.Fprintf(out, "# HELP dwe_world_anchored_plans_total Anchored plan storage attempts by outcome.\n# TYPE dwe_world_anchored_plans_total counter\n"+
			"dwe_world_anchored_plans_total{outcome=\"committed\"} %d\ndwe_world_anchored_plans_total{outcome=\"replayed\"} %d\n"+
			"dwe_world_anchored_plans_total{outcome=\"fallback\"} %d\ndwe_world_anchored_plans_total{outcome=\"error\"} %d\n",
			c.anchoredPlanWrites.Load(), c.anchoredPlanReplays.Load(), c.anchoredPlanFallbacks.Load(), c.anchoredPlanErrors.Load())
	}
	fmt.Fprintf(out, "# HELP dwe_world_latest_tick_seconds Wall time of the latest worker tick in seconds.\n# TYPE dwe_world_latest_tick_seconds gauge\ndwe_world_latest_tick_seconds %g\n",
		time.Duration(c.movementTick.length.Load()).Seconds())
	fmt.Fprintf(out, "# HELP dwe_world_latest_tick_lag_seconds Scheduling lag of the latest tick in seconds.\n# TYPE dwe_world_latest_tick_lag_seconds gauge\ndwe_world_latest_tick_lag_seconds %g\n",
		time.Duration(c.movementTick.lag.Load()).Seconds())
	fmt.Fprintf(out, "# HELP dwe_world_real_entities Number of entities owned by the worker.\n# TYPE dwe_world_real_entities gauge\ndwe_world_real_entities %d\n", real)
	fmt.Fprintf(out, "# HELP dwe_world_active_entities Number of owned entities with nonzero velocity.\n# TYPE dwe_world_active_entities gauge\ndwe_world_active_entities %d\n", active)
	fmt.Fprintf(out, "# HELP dwe_world_pending_timers Number of pending timers on locally owned entities.\n# TYPE dwe_world_pending_timers gauge\ndwe_world_pending_timers %d\n", pending)
	fmt.Fprintf(out, "# HELP dwe_world_cached_ghosts Number of cached replica entries across server interest regions.\n# TYPE dwe_world_cached_ghosts gauge\ndwe_world_cached_ghosts %d\n", n.cache.ReplicaCount())
	fmt.Fprintf(out, "# HELP dwe_world_latest_aoi_pairs Number of pairs observed in the latest AOI queries.\n# TYPE dwe_world_latest_aoi_pairs gauge\ndwe_world_latest_aoi_pairs %d\n", c.aoiPairs.Load())
	fmt.Fprintf(out, "# HELP dwe_world_replica_bytes_total Encoded bytes sent in replica frames.\n# TYPE dwe_world_replica_bytes_total counter\ndwe_world_replica_bytes_total %d\n", c.wireBytes.Load())
	fmt.Fprintf(out, "# HELP dwe_world_cross_rpc_total Number of cross-cell authority RPC attempts.\n# TYPE dwe_world_cross_rpc_total counter\ndwe_world_cross_rpc_total %d\n", c.crossCalls.Load())
	fmt.Fprintf(out, "# HELP dwe_world_handoffs_total Number of source-initiated handoff attempts.\n# TYPE dwe_world_handoffs_total counter\ndwe_world_handoffs_total %d\n", c.handoffs.Load())
	fmt.Fprintf(out, "# HELP dwe_world_handoff_failures_total Number of source-initiated handoff attempts returning errors.\n# TYPE dwe_world_handoff_failures_total counter\ndwe_world_handoff_failures_total %d\n", c.handoffFailures.Load())
	fmt.Fprintf(out, "# HELP dwe_world_handoff_batches_total Number of source-initiated handoff batches.\n# TYPE dwe_world_handoff_batches_total counter\ndwe_world_handoff_batches_total %d\n", c.handoffBatches.Load())
	fmt.Fprintf(out, "# HELP dwe_world_handoff_batched_entities_total Number of entities attempted via source handoff batches.\n# TYPE dwe_world_handoff_batched_entities_total counter\ndwe_world_handoff_batched_entities_total %d\n", c.batchedHandoffs.Load())
	fmt.Fprintf(out, "# HELP dwe_world_handoff_batch_recoveries_total Number of handoff batches that entered individual reconciliation.\n# TYPE dwe_world_handoff_batch_recoveries_total counter\ndwe_world_handoff_batch_recoveries_total %d\n", c.handoffBatchRecoveries.Load())
	fmt.Fprintf(out, "# HELP dwe_world_handoff_seconds_total Cumulative elapsed time of source-initiated handoff attempts in seconds.\n# TYPE dwe_world_handoff_seconds_total counter\ndwe_world_handoff_seconds_total %g\n",
		time.Duration(c.handoffNanos.Load()).Seconds())
}

func writeLosslessMotionPageMetrics(out io.Writer, metrics authority.LosslessMotionPageMetrics) {
	const mode = "dwe_world_motion_lossless_pages_enabled"
	const pages = "dwe_world_motion_lossless_encode_total"
	const encoded = "dwe_world_motion_lossless_encoded_bytes_total"
	const saved = "dwe_world_motion_lossless_saved_bytes_total"
	io.WriteString(out, "# HELP "+mode+" Whether this Worker uses V3 lossless motion pages.\n# TYPE "+mode+" gauge\n"+mode+" 1\n")
	io.WriteString(out, "# HELP "+pages+" Motion page encoding outputs, including later rejected writes.\n# TYPE "+pages+" counter\n")
	fmt.Fprintf(out, "%s{format=\"v3\"} %d\n%s{format=\"v2_fallback\"} %d\n", pages, metrics.V3Pages, pages, metrics.V2FallbackPages)
	fmt.Fprintf(out, "# HELP %s Bytes emitted by the lossless motion page encoder.\n# TYPE %s counter\n%s %d\n", encoded, encoded, encoded, metrics.EncodedBytes)
	fmt.Fprintf(out, "# HELP %s Bytes saved by successful encodings relative to the original V2 encoding.\n# TYPE %s counter\n%s %d\n", saved, saved, saved, metrics.SavedBytes)
}
