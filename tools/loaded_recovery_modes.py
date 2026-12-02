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
STRICT_OFFER_MODES = frozenset((STICKY_10K_MODE, STICKY_25K_MODE, STICKY_25K_SOAK_MODE))


def soak_compaction_tuning(mode, batch_limit, *, guarded_motion_v2):
    if batch_limit is not None and (mode != STICKY_25K_SOAK_MODE or not guarded_motion_v2):
        raise ValueError(f"{SOAK_COMPACTION_LIMIT_FLAG} requires {STICKY_25K_SOAK_MODE} and --guarded-motion-v2")
    return etcd_compaction.tuning(batch_limit=batch_limit)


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
