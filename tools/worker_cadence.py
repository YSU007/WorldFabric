"""Sample and evaluate per-Worker Tick cadence during a bot workload."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.client import HTTPException
import json
import math
from pathlib import Path
from threading import Event, Thread
import time

from metrics_http import CONNECTION_FIELD, COUNTS_FIELD, connection_counts, count_connection


METRICS_RESPONSE_LIMIT = 2 << 20


def add_tick_arguments(parser):
    parser.add_argument("--tick-sample-ms", type=int, default=0,
                        help="Worker Tick counter scrape interval (100–60000 ms, 0 disables)")
    parser.add_argument("--min-worker-tick-hz", type=float,
                        help="minimum measured successful Tick Hz per Worker (requires sampling)")


def validate_tick_arguments(args):
    if args.tick_sample_ms != 0 and not 100 <= args.tick_sample_ms <= 60000:
        raise ValueError("tick-sample-ms must be 0 or between 100 and 60000")
    if args.min_worker_tick_hz is not None and (
        not args.tick_sample_ms or not math.isfinite(args.min_worker_tick_hz) or args.min_worker_tick_hz <= 0
    ):
        raise ValueError("min-worker-tick-hz requires Tick sampling and a finite positive frequency")


_ATTEMPTS = "dwe_world_ticks_total"
_FAILURES = "dwe_world_tick_failures_total"
_HANDOFF_ELAPSED = "dwe_world_handoff_seconds_total"
_MIN_GATE_COVERAGE = 0.8
_MAX_UINT64 = (1 << 64) - 1
SAMPLE_WINDOW_FIELD = "sample_window"
CONSERVATIVE_HZ_FIELD = "conservative_success_hz"
POSSIBLE_FAILURES_FIELD = "possible_tick_failures"
BRACKETED_FAILURES_FIELD = "bracketed_tick_failures"
_OLDEST_DUE = "dwe_world_work_tick_oldest_due_seconds"
_GO_RUNTIME_METRICS = {
    "dwe_go_gc_cycles_total": ("gc_cycles", int),
    "dwe_go_heap_allocated_bytes_total": ("heap_allocated_bytes", int),
    "dwe_go_gc_pause_seconds_total": ("gc_pause_wall_seconds", float),
    "dwe_go_cpu_gc_seconds_total": ("gc_cpu_seconds", float),
    "dwe_go_cpu_gc_pause_seconds_total": ("gc_pause_cpu_seconds", float),
    "dwe_go_cpu_gc_mark_idle_seconds_total": ("gc_idle_mark_cpu_seconds", float),
    "dwe_go_cpu_available_seconds_total": ("available_cpu_seconds", float),
    "dwe_go_cpu_user_seconds_total": ("user_cpu_seconds", float),
}
_GO_RUNTIME_FIELDS = {field: kind for field, kind in _GO_RUNTIME_METRICS.values()}
_FLOAT_OPTIONAL_COUNTS = frozenset((_HANDOFF_ELAPSED, _OLDEST_DUE)) | {
    metric for metric, (_, kind) in _GO_RUNTIME_METRICS.items() if kind is float
}
DEADLINE_INDEX_KINDS = (
    "attempt", "success", "deadline_rows", "recovery_rows", "canonical_rows", "projection_attempt", "projection_success",
)
TIMER_TARGET_FINALIZE_KINDS = ("requested", "confirmed", "unsupported", "unresolved", "target_applied")
TICK_CATCHUP_OUTCOMES = ("retained", "skipped")
COMPACT_GUARD_REUSE_KINDS = ("attempted_reads", "reused_rows", "miss_rows", "full_samples", "stopped_rows")
MOTION_TICK_VELOCITY_OUTCOMES = ("queued", "committed", "fallback", "unknown")
EVENT_PROJECTION_PATCH_KINDS = ("publications", "changes", "rebuilt_pages", "copied_rows")
_OPTIONAL_HISTOGRAMS = {
    "guarded_velocity_lock_held": ("dwe_world_guarded_velocity_lock_held_seconds", "path", ("command",)),
    "motion_lock_wait": ("dwe_world_motion_lock_wait_seconds", "path", ("tick", "command")),
    "work_tick_sample": ("dwe_world_work_tick_sample_stage_duration_seconds", "stage",
                         ("marker_range", "canonical_read", "decode_merge", "fused_read", "compact_fused_read")),
    "sticky_motion_prelock": ("dwe_world_sticky_motion_prelock_seconds", "phase",
                              ("read", "adopted", "fallback", "hold")),
    "durable_tick_stages": ("dwe_world_durable_tick_stage_duration_seconds", "stage",
                            ("sample", "motion_batch", "entity_jobs", "publish")),
    "handoff_batch_stages": ("dwe_world_handoff_batch_stage_duration_seconds", "stage",
                            ("prepare", "peer_ready", "commit", "peer_activate", "peer_finalize", "finalize_witness")),
    "handoff_batch_prepare": ("dwe_world_handoff_batch_prepare_duration_seconds", "part",
                             ("stripe_wait", "authority_store")),
}
_OPTIONAL_SERIES = {
    f'{metric}_{suffix}{{{label}="{value}"}}': (group, value, key, parse)
    for group, (metric, label, values) in _OPTIONAL_HISTOGRAMS.items()
    for value in values
    for suffix, key, parse in (("count", "count", int), ("sum", "sum_seconds", float))
}
_OPTIONAL_SERIES.update({
    f"dwe_world_event_timer_settlement_delay_seconds_{suffix}": ("event_timer_settlement_delay", "timer", key, parse)
    for suffix, key, parse in (("count", "count", int), ("sum", "sum_seconds", float))
})

_OPTIONAL_COUNTS = {
    **{metric: ("go_runtime", field) for metric, (field, _) in _GO_RUNTIME_METRICS.items()},
    "dwe_world_handoffs_total": ("scalar_handoffs", "attempts"),
    "dwe_world_handoff_failures_total": ("scalar_handoffs", "failures"),
    _HANDOFF_ELAPSED: ("scalar_handoffs", "sum_seconds"),
    _OLDEST_DUE: ("work_tick_oldest_due", "seconds"),
    "dwe_world_motion_batch_acknowledged_total": ("motion_batches", "acknowledged"),
    "dwe_world_motion_batch_rows_acknowledged_total": ("motion_batches", "rows_acknowledged"),
    "dwe_world_motion_batch_splits_total": ("motion_batches", "splits"),
    "dwe_world_motion_batch_unknown_total": ("motion_batches", "unknown"),
    **{
        f'dwe_world_motion_page_guard_batches_total{{outcome="{outcome}"}}': ("motion_page_guard_batches", outcome)
        for outcome in ("attempted", "applied", "fallback")
    },
    **{
        f'dwe_world_work_tick_compact_guard_reuse_total{{kind="{kind}"}}': ("compact_guard_reuse", kind)
        for kind in COMPACT_GUARD_REUSE_KINDS
    },
    **{
        f'dwe_world_motion_tick_velocity_total{{outcome="{outcome}"}}': ("motion_tick_velocity", outcome)
        for outcome in MOTION_TICK_VELOCITY_OUTCOMES
    },
    "dwe_world_work_tick_compact_guard_rebased_rows_total": ("compact_guard_rebase", "rebased_rows"),
    "dwe_world_motion_tick_velocity_wait_fallback_total": ("motion_tick_velocity_wait", "fallback"),
    "dwe_world_motion_cold_velocity_attempts_total": ("motion_cold_velocity", "attempts"),
    "dwe_world_motion_cold_velocity_inputs_total": ("motion_cold_velocity", "inputs"),
    **{
        f'dwe_world_motion_page_guard_opt_total{{outcome="{outcome}"}}': ("motion_guard_batch_opt", outcome)
        for outcome in ("stops_committed", "inputs_released", "inputs_planned", "overlays_pruned")
    },
    "dwe_world_motion_page_guard_overlay_saved_bytes_total": ("motion_guard_batch_opt", "overlay_saved_bytes"),
    **{
        f'dwe_world_motion_lossless_encode_total{{format="{mode}"}}': ("motion_lossless", mode)
        for mode in ("v3", "v2_fallback")
    },
    "dwe_world_motion_lossless_encoded_bytes_total": ("motion_lossless", "encoded_bytes"),
    "dwe_world_motion_lossless_saved_bytes_total": ("motion_lossless", "saved_bytes"),
    "dwe_world_event_polls_total": ("event_polls", "attempts"),
    "dwe_world_hybrid_coalesced_passes_total": ("hybrid_cadence", "coalesced_passes"),
    "dwe_world_event_poll_failures_total": ("event_polls", "failures"),
    "dwe_world_etcd_leader_read_hint_active": ("etcd_leader_read_hint", "active"),
    "dwe_world_etcd_leader_write_hint_active": ("etcd_leader_write_hint", "active"),
    **{
        f'dwe_world_work_tick_compact_read_fusion_total{{outcome="{outcome}"}}': ("compact_read_fusion", outcome)
        for outcome in ("attempted", "used", "fallback")
    },
    "dwe_world_retained_regions": ("replica_leases", "regions"),
    "dwe_world_retained_observer_refs": ("replica_leases", "observer_refs"),
    "dwe_world_supplier_replica_leases": ("replica_leases", "supplier"),
    **{
        f'dwe_world_motion_ack_velocity_total{{outcome="{kind}"}}': ("motion_ack_velocity", kind)
        for kind in ("hit", "no_proof", "inapplicable", "compare_fallback", "unknown")
    },
    **{
        f'dwe_world_work_tick_revision_hint_total{{kind="{kind}"}}': ("work_tick_revision_hints", kind)
        for kind in ("attempted_reads", "fallback_reads", "candidate_rows", "verified_rows")
    },
    **{
        f'dwe_world_work_tick_sample_items_total{{kind="{kind}"}}': ("work_tick_items", kind)
        for kind in ("marker_rows", "canonical_requests", "canonical_requested_keys", "canonical_values",
                     "timer_rows_cached", "timer_rows_reused", "canonical_settled_stationary_rows",
                     "settled_rows_cached", "settled_rows_reused")
    },
    **{
        f'dwe_world_work_tick_marker_delta_total{{kind="{kind}"}}': ("work_tick_marker_delta", kind)
        for kind in ("attempted_reads", "proved_reads", "fallback_reads", "changed_rows", "full_rows",
                     "departure_checks", "departures_proved_absent")
    },
    **{
        f'dwe_world_work_tick_marker_watch_total{{kind="{kind}"}}': ("work_tick_marker_watch", kind)
        for kind in ("attempted_reads", "proved_reads", "fallback_reads", "events", "deletes")
    },
    **{
        f'dwe_world_work_tick_roster_ack_total{{outcome="{outcome}"}}': ("work_tick_roster_ack", outcome)
        for outcome in ("stop_attempt", "stop_confirmed", "stop_compare_miss", "stop_budget_skip", "stop_unknown",
                        "cold_attempt", "cold_confirmed", "cold_compare_miss", "cold_budget_skip", "cold_unknown",
                        "cold_stop_eligible", "cold_stop_confirmed", "cold_stop_fallback",
                        "publish", "publish_miss", "cache_publish_miss")
    },
    **{
        f'dwe_world_work_tick_roster_watch_floor_total{{outcome="{outcome}"}}': ("work_tick_roster_watch_floor", outcome)
        for outcome in ("attempt", "proof", "retained_behind", "ahead", "fallback")
    },
    **{
        f'dwe_world_work_tick_roster_stamp_total{{outcome="{outcome}"}}': ("work_tick_roster_stamp", outcome)
        for outcome in ("attempt", "proof", "miss")
    },
    **{
        f'dwe_world_work_tick_roster_cold_shards_total{{kind="{kind}"}}': ("work_tick_roster_cold_shards", kind)
        for kind in ("shards_shared", "rows_copied")
    },
    "dwe_world_work_roster_cold_cache_rows": ("work_tick_roster_cold_cache", "rows"),
    "dwe_world_work_roster_cold_cache_encoded_bytes": ("work_tick_roster_cold_cache", "encoded_bytes"),
    **{
        f'dwe_world_work_tick_compact_base_hint_total{{kind="{kind}"}}': ("work_tick_compact_base_hints", kind)
        for kind in ("attempted_reads", "fallback_reads", "reused_rows")
    },
    **{
        f'dwe_world_work_tick_marker_prefetch_total{{kind="{kind}"}}': ("work_tick_marker_prefetch", kind)
        for kind in ("attempted_reads", "requested_rows", "reused_rows")
    },
    **{
        f'dwe_world_work_tick_deadline_index_total{{kind="{kind}"}}': ("work_tick_deadline_index", kind)
        for kind in DEADLINE_INDEX_KINDS
    },
    **{
        f'dwe_world_timer_target_finalize_total{{kind="{kind}"}}': ("timer_target_finalize", kind)
        for kind in TIMER_TARGET_FINALIZE_KINDS
    },
    "dwe_world_tick_catchup_max_retained": ("worker_tick_catchup", "max_retained"),
    **{
        f'dwe_world_tick_catchup_deadlines_total{{outcome="{outcome}"}}': ("worker_tick_catchup", outcome)
        for outcome in TICK_CATCHUP_OUTCOMES
    },
    **{
        f'dwe_world_event_projection_patch_total{{kind="{kind}"}}': ("event_projection_patch", kind)
        for kind in EVENT_PROJECTION_PATCH_KINDS
    },
}


def tick_counters(body):
    sample = _worker_metrics(body)
    return sample["attempts"], sample["failures"]


def _worker_metrics(body):
    counters = {}
    histograms = {}
    optional_counts = {}
    for line in body.decode().splitlines():
        fields = line.split(maxsplit=2)
        if not fields:
            continue
        name = fields[0]
        if name in (_ATTEMPTS, _FAILURES):
            if len(fields) != 2 or name in counters:
                raise ValueError("invalid Worker Tick series")
            counters[name] = int(fields[1])
        elif name in _OPTIONAL_COUNTS:
            group, label = _OPTIONAL_COUNTS[name]
            values = optional_counts.setdefault(group, {})
            value = None
            if len(fields) == 2 and label not in values:
                try:
                    parse = float if name in _FLOAT_OPTIONAL_COUNTS else int
                    number = parse(fields[1])
                    if number >= 0 and (_MAX_UINT64 >= number if parse is int else math.isfinite(number)):
                        value = number
                except ValueError:
                    pass
            values[label] = value
        elif name in _OPTIONAL_SERIES:
            group, label, key, parse = _OPTIONAL_SERIES[name]
            values = histograms.setdefault(group, {}).setdefault(label, {})
            value = None
            if len(fields) == 2 and key not in values:
                try:
                    number = parse(fields[1])
                    if number >= 0 and (_MAX_UINT64 >= number if parse is int else math.isfinite(number)):
                        value = number
                except ValueError:
                    pass
            values[key] = value
    if len(counters) != 2 or not 0 <= counters[_FAILURES] <= counters[_ATTEMPTS]:
        raise ValueError("invalid Worker Tick counters")
    result = {"attempts": counters[_ATTEMPTS], "failures": counters[_FAILURES]}
    result.update(optional_counts)
    for group, histograms_by_label in histograms.items():
        result[group] = {
            label: values if len(values) == 2 and None not in values.values() else None
            for label, values in histograms_by_label.items()
        }
    return result


def _sample(stream, workers, interval, stop, fetch_metrics, describe_error, sampler=None):
    while not stop.is_set():
        started = time.monotonic()
        for worker in workers:
            if stop.is_set():
                return
            row = {
                "worker": worker,
                "started_unix_ns": time.time_ns(),
                "started_monotonic_ns": time.monotonic_ns(),
            }
            try:
                row.update(_worker_metrics(fetch_metrics(worker)))
            except (OSError, ValueError, HTTPException) as err:
                row["error"] = describe_error(err)
            if sampler is not None:
                row[CONNECTION_FIELD] = sampler.last_connection
            row["ended_monotonic_ns"] = time.monotonic_ns()
            row["ended_unix_ns"] = time.time_ns()
            stream.write(json.dumps(row) + "\n")
        stream.flush()
        stop.wait(max(0, interval - (time.monotonic() - started)))


@contextmanager
def collect_worker_ticks(path, workers, interval_ms, fetch_metrics, describe_error=str, *, sampler=None):
    stop = Event()
    with path.open("w") as stream:
        thread = Thread(target=_sample, args=(stream, tuple(workers), interval_ms / 1000, stop,
                                              fetch_metrics, describe_error, sampler))
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()


@dataclass
class _HistogramWindow:
    samples: int = 0
    first: tuple | None = None
    last: tuple | None = None
    reset: bool = False

    def add(self, counters):
        if counters is None:
            return
        self.samples += 1
        sample = (counters["count"], counters["sum_seconds"])
        if self.first is None:
            self.first = sample
        elif sample[0] < self.last[0] or sample[1] < self.last[1]:
            self.reset = True
        self.last = sample

    def report(self, expected_samples, scrape_errors):
        if self.reset:
            return {"status": "unavailable", "issue": "counter_reset"}
        if scrape_errors or self.samples != expected_samples:
            return {"status": "unavailable", "issue": "missing_or_invalid_samples"}
        count, seconds = (end - start for start, end in zip(self.first, self.last))
        if not count and seconds:
            return {"status": "unavailable", "issue": "inconsistent_counter_delta"}
        return {
            "status": "measured",
            "count": count,
            "sum_seconds": seconds,
            "mean_seconds": seconds / count if count else None,
        }


@dataclass
class _EventPollWindow:
    samples: int = 0
    first: tuple[int, int] | None = None
    last: tuple[int, int] | None = None
    reset: bool = False

    def add(self, counters):
        if not isinstance(counters, dict):
            return
        attempts, failures = (counters.get(name) for name in ("attempts", "failures"))
        if type(attempts) is not int or type(failures) is not int or not 0 <= failures <= attempts <= _MAX_UINT64:
            return
        sample = attempts, failures
        self.samples += 1
        if self.first is None:
            self.first = sample
        elif any(current < previous for current, previous in zip(sample, self.last)):
            self.reset = True
        self.last = sample

    def report(self, scrapes, scrape_errors, elapsed):
        if self.reset:
            return {"status": "unavailable", "issue": "counter_reset"}
        if self.samples != scrapes or scrape_errors:
            return {"status": "unavailable", "issue": "missing_or_invalid_samples"}
        attempts, failures = (end - start for start, end in zip(self.first, self.last))
        if failures > attempts:
            return {"status": "unavailable", "issue": "inconsistent_counter_delta"}
        successes = attempts - failures
        return {
            "status": "measured",
            "attempts": attempts,
            "failures": failures,
            "successes": successes,
            "attempt_hz": attempts * 1_000_000_000 / elapsed,
            "success_hz": successes * 1_000_000_000 / elapsed,
        }


@dataclass
class _RuntimeCounterWindow:
    samples: int = 0
    first: int | float | None = None
    last: int | float | None = None
    reset: bool = False

    def add(self, value, kind):
        if type(value) is int:
            valid = 0 <= value <= _MAX_UINT64
        else:
            valid = kind is float and type(value) is float and 0 <= value < math.inf
        if not valid:
            return
        self.samples += 1
        if self.first is None:
            self.first = value
        elif value < self.last:
            self.reset = True
        self.last = value

    def report(self, scrapes, scrape_errors):
        if self.reset:
            return {"status": "unavailable", "issue": "counter_reset"}
        if self.samples != scrapes or scrape_errors:
            return {"status": "unavailable", "issue": "missing_or_invalid_samples"}
        return {"status": "measured", "delta": self.last - self.first}


@dataclass
class _WorkerWindow:
    samples: int = 0
    scrape_errors: int = 0
    first: tuple | None = None
    last: tuple | None = None
    max_sample_gap_ns: int = 0
    issue: str = ""
    histograms: dict[str, dict[str, _HistogramWindow]] = field(default_factory=dict)
    event_polls: _EventPollWindow | None = None
    go_runtime: dict[str, _RuntimeCounterWindow] = field(default_factory=dict)

    def add(self, row):
        if "error" in row:
            self.scrape_errors += 1
            return
        self.samples += 1
        observed_at = (row["started_monotonic_ns"] + row["ended_monotonic_ns"]) // 2
        sample = (observed_at, row["attempts"], row["failures"])
        if self.first is None:
            self.first = sample
        else:
            gap = observed_at - self.last[0]
            if gap <= 0:
                self.issue = "unordered_samples"
            if sample[1] < self.last[1] or sample[2] < self.last[2]:
                self.issue = "counter_reset"
            self.max_sample_gap_ns = max(self.max_sample_gap_ns, gap)
        self.last = sample
        if "event_polls" in row:
            if self.event_polls is None:
                self.event_polls = _EventPollWindow()
            self.event_polls.add(row["event_polls"])
        runtime_values = row.get("go_runtime")
        if isinstance(runtime_values, dict):
            for name, value in runtime_values.items():
                kind = _GO_RUNTIME_FIELDS.get(name)
                if kind is not None:
                    if name not in self.go_runtime:
                        self.go_runtime[name] = _RuntimeCounterWindow()
                    self.go_runtime[name].add(value, kind)
        for group in _OPTIONAL_HISTOGRAMS:
            if group in row:
                windows = self.histograms.setdefault(group, {})
                for label, counters in row[group].items():
                    if label not in windows:
                        windows[label] = _HistogramWindow()
                    windows[label].add(counters)

    def report(self, duration):
        result = {"samples": self.samples, "scrape_errors": self.scrape_errors}
        issue = self.issue
        if duration <= 0:
            issue = "workload_window_unavailable"
        elif self.samples < 2:
            issue = "insufficient_samples"
        if issue:
            return {**result, "status": "unavailable", "issue": issue}
        elapsed, attempts, failures = (end - start for start, end in zip(self.first, self.last))
        if elapsed > duration:
            return {**result, "status": "unavailable", "issue": "inconsistent_clock_window"}
        if failures > attempts:
            return {**result, "status": "unavailable", "issue": "inconsistent_counter_delta"}
        successes = attempts - failures
        result.update({
            "status": "measured",
            "covered_ns": elapsed,
            "coverage": elapsed / duration,
            "max_sample_gap_ns": self.max_sample_gap_ns,
            "attempts": attempts,
            "failures": failures,
            "successes": successes,
            "attempt_hz": attempts * 1_000_000_000 / elapsed,
            "success_hz": successes * 1_000_000_000 / elapsed,
        })
        for group, windows in self.histograms.items():
            result[group] = {
                label: window.report(self.samples, self.scrape_errors)
                for label, window in windows.items()
            }
        if self.event_polls is not None:
            result["event_polls"] = self.event_polls.report(self.samples, self.scrape_errors, elapsed)
        if self.go_runtime:
            result["go_runtime"] = {
                name: window.report(self.samples, self.scrape_errors)
                for name, window in self.go_runtime.items()
            }
        return result


def summarize_worker_ticks(rows, report, workers, *, persistent_sampler=False, sample_window=None):
    start, end = (report.get(name, 0) for name in ("workload_started_unix_ns", "workload_ended_unix_ns"))
    duration = end - start if start > 0 else 0
    elapsed = report.get("workload", {}).get("elapsed_ns")
    if duration != elapsed:
        duration = 0
    windows = {worker: _WorkerWindow() for worker in workers}
    connections = connection_counts() if persistent_sampler else None
    possible_counters = {}
    if duration > 0:
        for row in rows:
            if sample_window is None:
                contained = start <= row["started_unix_ns"] <= row["ended_unix_ns"] <= end
            else:
                if not sample_window.overlaps(row):
                    continue
                contained = sample_window.contains(row)
                name = row["worker"]
                if "error" in row:
                    if not contained:
                        windows[name].scrape_errors += 1
                else:
                    current = (row["attempts"], row["failures"])
                    first, previous = possible_counters.get(name, (current, current))
                    if current[0] < previous[0] or current[1] < previous[1] or current[1] > current[0]:
                        windows[name].issue = "invalid_possible_window_counters"
                    possible_counters[name] = (first, current)
            if contained:
                windows[row["worker"]].add(row)
                if connections is not None:
                    count_connection(connections, row)
    summary = {
        "workload_started_unix_ns": start,
        "workload_ended_unix_ns": end,
        "workload_ns": duration,
        "workers": {worker: window.report(duration) for worker, window in windows.items()},
    }
    if sample_window is not None:
        summary[SAMPLE_WINDOW_FIELD] = sample_window.manifest()
        for worker, result in summary["workers"].items():
            if result["status"] == "measured":
                first, last = possible_counters[worker]
                result[POSSIBLE_FAILURES_FIELD] = last[1] - first[1]
                result[CONSERVATIVE_HZ_FIELD] = result["successes"] * 1_000_000_000 / duration
    if connections is not None:
        summary[COUNTS_FIELD] = connections
    if report.get("hybrid_coalesce_due"):
        summary["hybrid_coalesce_due"] = True
    if "hybrid_event_interval_ns" in report:
        summary["hybrid_event_interval_ns"] = report["hybrid_event_interval_ns"]
        for result in summary["workers"].values():
            result.setdefault("event_polls", {
                "status": "unavailable", "issue": result.get("issue", "missing_or_invalid_samples"),
            })
    return summary


def summarize_worker_tick_segments(rows, report, workers, segment_ns):
    """Measure complete, non-overlapping portions of the declared workload."""
    start = report["workload_started_unix_ns"]
    end = report["workload_ended_unix_ns"]
    duration = end - start
    if not 0 < start < end or duration != report["workload"]["elapsed_ns"]:
        raise ValueError("workload window and measured elapsed time must agree")
    if not 0 < segment_ns <= duration or duration % segment_ns:
        raise ValueError("segment length must divide the workload window")
    workers = tuple(workers)
    if not workers or len(set(workers)) != len(workers):
        raise ValueError("expected distinct Worker IDs")
    segments = [{worker: _WorkerWindow() for worker in workers} for _ in range(duration // segment_ns)]
    for row in rows:
        left, right = row["started_unix_ns"], row["ended_unix_ns"]
        if not start <= left <= right <= end or left == end:
            continue
        segment = (left - start) // segment_ns
        if right <= start + (segment + 1) * segment_ns:
            segments[segment][row["worker"]].add(row)
    return [{
        "workload_started_unix_ns": start + i * segment_ns,
        "workload_ended_unix_ns": start + (i + 1) * segment_ns,
        "workload_ns": segment_ns,
        "workers": {worker: window.report(segment_ns) for worker, window in samples.items()},
    } for i, samples in enumerate(segments)]


def check_worker_tick_gate(summary, min_hz):
    failures = []
    for worker, result in summary["workers"].items():
        if result["status"] != "measured":
            failures.append(f"{worker}: {result['issue']}")
        elif result["coverage"] < _MIN_GATE_COVERAGE or result["scrape_errors"]:
            failures.append(f"{worker}: coverage {result['coverage']:.1%}, {result['scrape_errors']} scrape errors")
        elif result["success_hz"] < min_hz:
            failures.append(f"{worker}: {result['success_hz']:.3f} successful Tick Hz below {min_hz:g}")
        elif SAMPLE_WINDOW_FIELD in summary and (
            result[POSSIBLE_FAILURES_FIELD] or result["failures"] or result.get(BRACKETED_FAILURES_FIELD, 0)
        ):
            failures.append(f"{worker}: Tick failures in the possible workload window")
        elif SAMPLE_WINDOW_FIELD in summary and result[CONSERVATIVE_HZ_FIELD] < min_hz:
            failures.append(f"{worker}: {result[CONSERVATIVE_HZ_FIELD]:.3f} full-window successful Tick Hz below {min_hz:g}")
    return {"min_success_hz": min_hz, "min_coverage": _MIN_GATE_COVERAGE, "failures": failures}


def _snapshot_failures(output, worker, when):
    path = output / f"worker-{worker.removeprefix('node-')}-{when}.prom"
    line_prefix = _FAILURES + " "
    matches = [line.removeprefix(line_prefix) for line in path.read_text().splitlines()
               if line.startswith(line_prefix)]
    if len(matches) != 1 or not matches[0].isascii() or not matches[0].isdigit():
        raise ValueError(f"{worker} invalid Tick failure counter in {when} snapshot")
    return int(matches[0])


def write_worker_cadence(output, report, workers, interval_ms, min_hz, *, persistent_sampler=False, sample_window=None):
    with (output / "worker-ticks.jsonl").open() as samples:
        summary = summarize_worker_ticks((json.loads(line) for line in samples), report, workers,
                                        persistent_sampler=persistent_sampler, sample_window=sample_window)
    summary["sample_interval_ms"] = interval_ms
    if sample_window is not None:
        for worker, result in summary["workers"].items():
            before, after = (_snapshot_failures(output, worker, when) for when in ("before", "after"))
            if after < before:
                result.update(status="unavailable", issue="Tick failure counter reset in boundary snapshots")
            result[BRACKETED_FAILURES_FIELD] = after - before
    if min_hz is not None:
        summary["gate"] = check_worker_tick_gate(summary, min_hz)
    (output / "worker-cadence.json").write_text(json.dumps(summary, indent=2) + "\n")
    return summary


def main():
    parser = argparse.ArgumentParser(description="Recompute successful Worker Tick rates for complete workload segments.")
    parser.add_argument("scenario", type=Path, help="capacity output directory with report and raw Worker samples")
    parser.add_argument("--segment-seconds", type=int, default=60, help="fixed segment length (default 60)")
    args = parser.parse_args()
    try:
        report = json.loads((args.scenario / "report.json").read_text())
        cadence = json.loads((args.scenario / "worker-cadence.json").read_text())
        with (args.scenario / "worker-ticks.jsonl").open() as samples:
            segments = summarize_worker_tick_segments(
                (json.loads(line) for line in samples), report, cadence["workers"], args.segment_seconds * 1_000_000_000,
            )
        if "gate" in cadence:
            for segment in segments:
                segment["gate"] = check_worker_tick_gate(segment, cadence["gate"]["min_success_hz"])
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(segments, indent=2))


if __name__ == "__main__":
    main()
