"""Fixed workload and fault settings shared by the loaded recovery tools."""

from dataclasses import dataclass, replace

import etcd_compaction


TICK_HZ = 20
SEED = 42
LEASE_SECONDS = 3
LEADER_FAULT_SECONDS = 20
WORKER_FAULT_SECONDS = 40
PLACEMENT_TIMER_SECONDS = 90
PLACEMENT_PAIR = ("coupled-cross-all", "sticky-cross-all")
STICKY_10K_MODE = "sticky-cross-10k"
STICKY_25K_MODE = "sticky-cross-25k"
STICKY_25K_SOAK_MODE = "sticky-cross-25k-soak"
SOAK_COMPACTION_LIMIT_FLAG = "--etcd-compaction-batch-limit"
PRECISE_WORKER_FAULT_FLAG = "--precise-worker-fault"
SETUP_BUDGET_FLAG = "--setup-budget-seconds"
REPLICA_QUERY_PARALLELISM_FLAG = "--replica-query-parallelism"
REPLICA_QUERY_PARALLELISM_FIELD = "replica_query_parallelism"
STANDBY_COLD_READ_FIELD = "standby_cold_read_parallelism"
STANDBY_COLD_READ_FLAG = "--standby-cold-read-parallelism"
STANDBY_COLD_READ_CONFIGS = "standby-cold-worker-configs.json"
STANDBY_COLD_READ_BEFORE = "standby-cold-before.prom"
STANDBY_COLD_READ_GAUGE = "dwe_world_standby_cold_read_parallelism"
STANDBY_COLD_READ_BATCHES = "dwe_world_standby_cold_parallel_batches_total"
GUARDED_BACKUP_ROUTE_FLAG = "--guarded-backup-route"
GUARDED_BACKUP_ROUTE_FIELD = "guarded_backup_route"
GUARDED_BACKUP_ROUTE_EVIDENCE = "guarded-backup-route.json"
GUARDED_INPUT_ENDPOINTS = "guarded_input_endpoints"
GUARDED_BACKUP_ACKS = "guarded_backup_acknowledgements"
STANDBY_FAILURE_PROBE_FLAG = "--standby-failure-probe-ms"
STANDBY_FAILURE_PROBE_FIELD = "standby_failure_probe_ms"
STANDBY_FAILURE_PROBE_CONFIG = "standby_failure_probe_grace"
STANDBY_FAILURE_PROBE_BEFORE = "standby-failure-probe-before.prom"
STANDBY_FAILURE_PROBE_GAUGE = "dwe_world_standby_failure_probe_grace_seconds"
STANDBY_EARLY_FENCE_COUNTER = "dwe_world_standby_early_fence_total"
WORKER_FAULT_PREPARE_NS = 750_000_000
WORKER_FAULT_MAX_LAG_NS = 50_000_000
WORKER_FAULT_TIME_PAIRS = ("preparation_started", "permit_received", "prekill")
STRICT_OFFER_MODES = frozenset((STICKY_10K_MODE, STICKY_25K_MODE, STICKY_25K_SOAK_MODE))


def soak_compaction_tuning(mode, batch_limit, *, guarded_motion_v2):
    if batch_limit is not None and (mode != STICKY_25K_SOAK_MODE or not guarded_motion_v2):
        raise ValueError(f"{SOAK_COMPACTION_LIMIT_FLAG} requires {STICKY_25K_SOAK_MODE} and --guarded-motion-v2")
    return etcd_compaction.tuning(batch_limit=batch_limit)


def validate_precise_fault_mode(mode, enabled, *, mmo_round_recovery):
    if enabled and (mode != STICKY_25K_SOAK_MODE or not mmo_round_recovery):
        raise ValueError(f"{PRECISE_WORKER_FAULT_FLAG} requires {STICKY_25K_SOAK_MODE} and --mmo-round-recovery")


def validate_replica_query_parallelism(mode, value):
    if value is not None and (mode != STICKY_25K_SOAK_MODE or type(value) is not int or not 2 <= value <= 16):
        raise ValueError(f"{REPLICA_QUERY_PARALLELISM_FLAG} requires {STICKY_25K_SOAK_MODE} and an integer from 2 to 16")


def validate_standby_cold_read(mode, parallelism, *, guarded_motion_v2):
    if parallelism is not None and (mode != STICKY_25K_SOAK_MODE or not guarded_motion_v2
                                    or type(parallelism) is not int or not 2 <= parallelism <= 4):
        raise ValueError(f"{STANDBY_COLD_READ_FLAG} requires guarded V2 in the 25k soak and an integer from 2 to 4")


def validate_guarded_backup_route(mode, enabled, *, guarded_motion_v2):
    if type(enabled) is not bool or enabled and (mode != STICKY_25K_SOAK_MODE or not guarded_motion_v2):
        raise ValueError(f"{GUARDED_BACKUP_ROUTE_FLAG} requires guarded V2 in the 25k soak")


def validate_standby_failure_probe(mode, milliseconds, *, guarded_motion_v2):
    if milliseconds is not None and (mode != STICKY_25K_SOAK_MODE or not guarded_motion_v2 or
                                     type(milliseconds) is not int or not 750 <= milliseconds < LEASE_SECONDS * 1000):
        raise ValueError(f"{STANDBY_FAILURE_PROBE_FLAG} requires guarded V2 in the 25k soak and 750–2999 ms")


def setup_budget(mode, override):
    if override is None:
        return MODES[mode].setup_timeout_seconds
    if mode != STICKY_25K_SOAK_MODE or type(override) is not int or not 1 <= override <= 600:
        raise ValueError(f"{SETUP_BUDGET_FLAG} requires {STICKY_25K_SOAK_MODE} and an integer from 1 to 600")
    return override


def recovery_process_timeout(mode, override):
    return max(330, setup_budget(mode, override) + MODES[mode].duration_seconds + 45)


def setup_wait_elapsed(record, marker_unix_ns, seconds):
    started, observed = (record[key] for key in ("started", "marker_observed"))
    elapsed = observed["monotonic_ns"] - started["monotonic_ns"]
    if (not 0 <= elapsed <= seconds * 1_000_000_000
            or not started["unix_ns"] <= marker_unix_ns <= observed["unix_ns"]):
        raise ValueError("Bot start marker was not witnessed within its setup budget")
    return elapsed


def validate_precise_fault_timing(observation, scheduled, permit):
    prepare, received, prekill = (observation[key] for key in WORKER_FAULT_TIME_PAIRS)
    if (observation["scheduled_unix_ns"] != scheduled
            or not scheduled - WORKER_FAULT_PREPARE_NS <= prepare["unix_ns"] <= received["unix_ns"] < scheduled
            or not scheduled <= prekill["unix_ns"] <= scheduled + WORKER_FAULT_MAX_LAG_NS):
        raise ValueError("precise Worker fault preparation or SIGKILL missed its scheduled bounds")
    if (not prepare["monotonic_ns"] <= observation["standby_checked_monotonic_ns"]
            <= observation["source_metrics_read_monotonic_ns"] <= observation["requested_monotonic_ns"]
            <= permit <= received["monotonic_ns"] <= prekill["monotonic_ns"]
            or prekill["monotonic_ns"] - permit > WORKER_FAULT_PREPARE_NS):
        raise ValueError("precise Worker fault did not use a fresh permit following live preparation")


@dataclass(frozen=True)
class LoadMode:
    workers: int
    entities: int
    movers: int
    observers: int
    duration_seconds: int = 120
    slot_seconds: int = 5
    worker_fault_seconds: int = WORKER_FAULT_SECONDS
    leader_fault_seconds: int = LEADER_FAULT_SECONDS
    placement_timer_seconds: int = PLACEMENT_TIMER_SECONDS
    arm_timeout_seconds: int = 90
    parallelism: int = 16
    distribution: str = "cross-all"
    placement: str | None = None
    setup_timeout_seconds: int = 80
    minimum_source_reals: int = 2


CROSS_ALL = LoadMode(workers=8, entities=5_000, movers=256, observers=256)
STICKY_10K = replace(CROSS_ALL, entities=10_000, movers=1_000, observers=1_000, parallelism=64, placement="sticky")
STICKY_25K = replace(STICKY_10K, entities=25_000, setup_timeout_seconds=200, minimum_source_reals=2_500)
MODES = {
    "pilot": LoadMode(workers=4, entities=512, movers=32, observers=32, duration_seconds=36,
                     slot_seconds=2, worker_fault_seconds=10, parallelism=8),
    "cross-all": CROSS_ALL,
    "hotspot": replace(CROSS_ALL, distribution="hotspot"),
    "coupled-cross-all": replace(CROSS_ALL, placement="coupled"),
    "sticky-cross-all": replace(CROSS_ALL, placement="sticky"),
    STICKY_10K_MODE: STICKY_10K,
    STICKY_25K_MODE: STICKY_25K,
    STICKY_25K_SOAK_MODE: replace(STICKY_25K, duration_seconds=600, leader_fault_seconds=240,
                                  worker_fault_seconds=360, placement_timer_seconds=480, arm_timeout_seconds=420),
}
PLACEMENT_MODES = {name: workload.placement for name, workload in MODES.items() if workload.placement is not None}
STICKY_MODES = frozenset(name for name, placement in PLACEMENT_MODES.items() if placement == "sticky")
