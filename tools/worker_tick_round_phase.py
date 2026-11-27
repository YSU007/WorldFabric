"""Attribute sampled Worker Tick cadence to phases of the fixed-offer round."""

import argparse
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal
import json
from pathlib import Path


NANOSECONDS = 1_000_000_000
METRICS = (
    ("motion_lock_wait", "tick"),
    ("work_tick_sample", "fused_read"),
    ("durable_tick_stages", "motion_batch"),
)


@dataclass
class Phase:
    buckets: set = field(default_factory=set)
    elapsed_ns: int = 0
    ticks: int = 0
    count: list = field(default_factory=lambda: [0] * len(METRICS))
    seconds: list = field(default_factory=lambda: [Decimal(0)] * len(METRICS))

    def record(self, key, newer, older):
        # Differences of midpoint sums retain sub-nanosecond precision.
        elapsed = newer["started_monotonic_ns"] + newer["ended_monotonic_ns"]
        elapsed -= older["started_monotonic_ns"] + older["ended_monotonic_ns"]
        attempts = newer["attempts"] - older["attempts"]
        failures = newer["failures"] - older["failures"]
        if elapsed <= 0 or not 0 <= failures <= attempts:
            raise ValueError(f"invalid tick counters or clock in bucket {key}")
        self.buckets.add(key)
        self.elapsed_ns += elapsed
        self.ticks += attempts - failures
        for i, (group, metric) in enumerate(METRICS):
            after, before = newer[group][metric], older[group][metric]
            count = after["count"] - before["count"]
            seconds = after["sum_seconds"] - before["sum_seconds"]
            if count < 0 or seconds < 0:
                raise ValueError(f"invalid {metric} counters in bucket {key}")
            self.count[i] += count
            self.seconds[i] += seconds

    def summary(self, index, bucket_ms):
        means = [round(total * 1_000 / count, 3) if count else None
                 for total, count in zip(self.seconds, self.count)]
        return {
            "phase_start_ms": index * bucket_ms,
            "worker_buckets": len(self.buckets),
            "successful_ticks": self.ticks,
            "weighted_worker_successful_hz": round(Decimal(2 * self.ticks * NANOSECONDS) / self.elapsed_ns, 3),
            "motion_lock_wait_ms": means[0],
            "fused_read_ms": means[1],
            "motion_batch_ms": means[2],
        }


def summarize(rows, report, workers, bucket_ms):
    start, end = report["workload_started_unix_ns"], report["workload_ended_unix_ns"]
    period, width = report["round_interval_ns"], bucket_ms * 1_000_000
    if not (report["paced"] and 0 < width <= period and period % width == 0 and end > start):
        raise ValueError("expected a paced workload and a bucket width dividing its round interval")

    previous = {}
    phases = defaultdict(Phase)
    for row in rows:
        worker = row["worker"]
        if workers and worker not in workers:
            continue
        older = previous.pop(worker, None)
        left, right = row["started_unix_ns"], row["ended_unix_ns"]
        if "error" in row or not start <= left <= right < end:
            continue
        bucket = (left - start) // width
        if (right - start) // width != bucket:
            continue
        key = worker, bucket
        if older is not None and older[0] == key:
            phases[bucket % (period // width)].record(key, row, older[1])
        previous[worker] = key, row
    if not phases:
        raise ValueError("no complete pairs of scrapes within a phase bucket")
    return [phases[index].summary(index, bucket_ms) for index in sorted(phases)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", type=Path, help="capacity directory containing report.json and worker-ticks.jsonl")
    parser.add_argument("--worker", action="append", help="include the specified Worker, repeat for additional Workers")
    parser.add_argument("--bucket-ms", type=int, default=1000, help="phase bucket width in milliseconds")
    args = parser.parse_args()
    try:
        report = json.loads((args.scenario / "report.json").read_text())
        with (args.scenario / "worker-ticks.jsonl").open() as snapshots:
            rows = (json.loads(line, parse_float=Decimal) for line in snapshots)
            result = summarize(rows, report, set(args.worker or ()), args.bucket_ms)
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(result, indent=2, default=float))


if __name__ == "__main__":
    main()
