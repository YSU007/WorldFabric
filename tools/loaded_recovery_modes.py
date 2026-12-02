"""Fixed workload and fault settings shared by the loaded recovery tools."""

from dataclasses import dataclass, replace


TICK_HZ = 20
SEED = 42
LEASE_SECONDS = 3
LEADER_FAULT_SECONDS = 20
WORKER_FAULT_SECONDS = 40
PLACEMENT_TIMER_SECONDS = 90
PLACEMENT_PAIR = ("coupled-cross-all", "sticky-cross-all")
STICKY_10K_MODE = "sticky-cross-10k"


@dataclass(frozen=True)
class LoadMode:
    workers: int
    entities: int
    movers: int
    observers: int
    duration_seconds: int = 120
    slot_seconds: int = 5
    worker_fault_seconds: int = WORKER_FAULT_SECONDS
    parallelism: int = 16
    distribution: str = "cross-all"
    placement: str | None = None


CROSS_ALL = LoadMode(workers=8, entities=5_000, movers=256, observers=256)
MODES = {
    "pilot": LoadMode(workers=4, entities=512, movers=32, observers=32, duration_seconds=36,
                     slot_seconds=2, worker_fault_seconds=10, parallelism=8),
    "cross-all": CROSS_ALL,
    "hotspot": replace(CROSS_ALL, distribution="hotspot"),
    "coupled-cross-all": replace(CROSS_ALL, placement="coupled"),
    "sticky-cross-all": replace(CROSS_ALL, placement="sticky"),
    STICKY_10K_MODE: replace(CROSS_ALL, entities=10_000, movers=1_000, observers=1_000, parallelism=64,
                             placement="sticky"),
}
PLACEMENT_MODES = {name: workload.placement for name, workload in MODES.items() if workload.placement is not None}
STICKY_MODES = frozenset(name for name, placement in PLACEMENT_MODES.items() if placement == "sticky")
