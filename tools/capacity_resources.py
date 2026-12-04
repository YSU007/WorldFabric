"""Bounded opt-in resource evidence for loopback capacity trials."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from http.client import HTTPException
import json
import math
import os
from pathlib import Path
import platform
import subprocess
from threading import Event, Thread
import time
from urllib.request import urlopen
from collections.abc import Callable

import darwin_etcd_mapping
import linux_io
from worker_profile import wait_for_workload_start


_MIN_INTERVAL_MS = 1000
_MAX_INTERVAL_MS = 60000
_METRICS_BYTES = 512 << 10
# Raw compaction buckets add several KiB per etcd scrape.
_EVIDENCE_BYTES = 24 << 20
_PROBE_TIMEOUT = 0.3
_PROC_ROOT = Path("/proc")
_PROC_STAT_BYTES = 4096
_ETCD_SERIES = {
    "etcd_server_has_leader",
    "etcd_server_is_leader",
    "etcd_server_leader_changes_seen_total",
    "etcd_server_proposals_committed_total",
    "etcd_server_proposals_applied_total",
    "etcd_server_proposals_failed_total",
    "etcd_server_proposals_pending",
    "etcd_server_slow_apply_total",
    "etcd_server_read_indexes_failed_total",
    "etcd_server_slow_read_indexes_total",
    "etcd_mvcc_put_total",
    "etcd_mvcc_db_total_size_in_bytes",
    "etcd_mvcc_db_total_size_in_use_in_bytes",
    "etcd_network_client_grpc_received_bytes_total",
    "etcd_network_client_grpc_sent_bytes_total",
    "go_goroutines",
    "go_memstats_heap_alloc_bytes",
    "go_memstats_heap_inuse_bytes",
    "go_memstats_heap_released_bytes",
    "go_memstats_last_gc_time_seconds",
    "go_gc_duration_seconds_count",
    "process_cpu_seconds_total",
    "process_resident_memory_bytes",
    "process_start_time_seconds",
}
ETCD_COMPACTION_HISTOGRAMS = {
    "db_pause": "etcd_debugging_mvcc_db_compaction_pause_duration_milliseconds",
    "index_pause": "etcd_debugging_mvcc_index_compaction_pause_duration_milliseconds",
    "db_total": "etcd_debugging_mvcc_db_compaction_total_duration_milliseconds",
}
_ETCD_HISTOGRAMS = {
    *ETCD_COMPACTION_HISTOGRAMS.values(),
    "etcd_disk_wal_fsync_duration_seconds",
    "etcd_disk_backend_commit_duration_seconds",
    "etcd_server_apply_duration_seconds",
    "etcd_server_read_index_duration_seconds",
}
_ETCD_SERIES.update(f"{metric}_{stat}" for metric in _ETCD_HISTOGRAMS for stat in ("bucket", "count", "sum"))
_WORKER_RUNTIME_SERIES = {
    "runtime.go.memory.heap_live",
    "runtime.go.memory.heap_released",
    "runtime.go.memory.mapped",
    "runtime.go.gc.cycles",
    "runtime.go.goroutines",
}



def add_resource_arguments(parser):
    for role in ("worker", "etcd", "bot"):
        parser.add_argument(f"--{role}-gomaxprocs", type=int,
                            help=f"override GOMAXPROCS only for {role} processes")
    for kind, label in (("etcd", "per-voter storage metrics"), ("process", "process CPU time and RSS"),
                        ("worker-runtime", "selected Management Worker heap and scheduling metrics")):
        parser.add_argument(f"--{kind}-sample-ms", type=int, default=0,
                            help=f"{label} interval ({_MIN_INTERVAL_MS}–{_MAX_INTERVAL_MS} ms, 0 disables)")
    parser.add_argument("--etcd-mapping-sample-ms", type=int, default=0,
                        help="macOS owned etcd file mapping interval (10000–60000 ms, 0 disables)")
    linux_io.add_argument(parser)


def validate_resource_arguments(args):
    for role in ("worker", "etcd", "bot"):
        value = getattr(args, f"{role}_gomaxprocs")
        if value is not None and value < 1:
            raise ValueError(f"{role}-gomaxprocs must be positive")
    for kind in ("etcd", "process", "worker_runtime"):
        value = getattr(args, f"{kind}_sample_ms", 0)
        if value != 0 and not _MIN_INTERVAL_MS <= value <= _MAX_INTERVAL_MS:
            raise ValueError(f"{kind}-sample-ms must be 0 or between {_MIN_INTERVAL_MS} and {_MAX_INTERVAL_MS}")
    mappings = getattr(args, "etcd_mapping_sample_ms", 0)
    if mappings and (platform.system() != "Darwin" or not 10000 <= mappings <= _MAX_INTERVAL_MS):
        raise ValueError("etcd-mapping-sample-ms requires macOS and a 10000–60000 ms interval")
    linux_io.validate_interval(getattr(args, "linux_io_sample_ms", 0))


def role_env_options(gomaxprocs):
    return {} if gomaxprocs is None else {"env": {**os.environ, "GOMAXPROCS": str(gomaxprocs)}}


def role_limits(args):
    limits = {}
    inherited = os.environ.get("GOMAXPROCS") or None
    for role in ("worker", "etcd", "bot"):
        override = getattr(args, f"{role}_gomaxprocs")
        if override is None:
            value, source = inherited, "environment" if inherited else "runtime-default"
        else:
            value, source = str(override), "override"
        limits[role] = {"gomaxprocs": value, "source": source}
    return limits


@dataclass(frozen=True)
class ResourceTarget:
    name: str
    role: str
    process: subprocess.Popen
    endpoint: str | None = None
    backend_path: Path | None = None
    open_endpoint: Callable = urlopen


@dataclass
class ResourceCapture:
    periods_ms: dict[str, int]
    targets: tuple[ResourceTarget, ...]
    marker_ns: int | None = None
    issue: str | None = None
    exhausted: bool = False
    size: int = 0
    samples: list[str] = field(default_factory=list)
    linux_io_capture: ResourceCapture | None = None

    def save(self, row):
        encoded = json.dumps(row, separators=(",", ":")) + "\n"
        if self.size + len(encoded) > _EVIDENCE_BYTES:
            self.exhausted = True
            return
        self.size += len(encoded)
        self.samples.append(encoded)


def selected_etcd_metrics(body):
    selected = {}
    for line in body.decode().splitlines():
        if not line or line.startswith("#"):
            continue
        parts = line.rsplit(maxsplit=1)
        if len(parts) != 2 or parts[0].partition("{")[0] not in _ETCD_SERIES:
            continue
        series, value = parts
        if series in selected or not math.isfinite(float(value)):
            raise ValueError("invalid selected etcd metric")
        selected[series] = value
    if not selected:
        raise ValueError("no selected metrics in etcd response")
    return selected


def fetch_etcd_metrics(endpoint):
    with urlopen(endpoint + "/metrics", timeout=_PROBE_TIMEOUT) as response:
        if response.status != 200:
            raise ValueError(f"etcd metrics returned HTTP {response.status}")
        body = response.read(_METRICS_BYTES + 1)
    if len(body) > _METRICS_BYTES:
        raise ValueError("etcd metrics exceeded the response size limit")
    return {"series": selected_etcd_metrics(body), "response_bytes": len(body)}


def fetch_worker_runtime_metrics(endpoint, worker, open_endpoint=urlopen):
    with open_endpoint(endpoint, timeout=_PROBE_TIMEOUT) as response:
        if response.status != 200:
            raise ValueError(f"Worker runtime metrics returned HTTP {response.status}")
        body = response.read(_METRICS_BYTES + 1)
    if len(body) > _METRICS_BYTES:
        raise ValueError("Worker runtime metrics exceeded the response size limit")
    rows = json.loads(body)
    if not isinstance(rows, list):
        raise ValueError("invalid Worker runtime metrics response")
    names = set()
    samples = []
    for row in rows:
        if not isinstance(row, dict) or row.get("name") not in _WORKER_RUNTIME_SERIES:
            continue
        name, value = row["name"], row.get("value")
        if (name in names or row.get("scope") != worker or row.get("source") != "go.runtime.metrics" or
                not isinstance(value, str) or not value.isascii() or not value.isdecimal() or not row.get("sampledAt")):
            raise ValueError("invalid selected Worker runtime metric")
        samples.append(row)
        names.add(name)
    if names != _WORKER_RUNTIME_SERIES:
        raise ValueError("missing selected Worker runtime metrics")
    return {"metrics": samples, "response_bytes": len(body)}


def _cpu_time_ns(value):
    # BSD ps prints [hours:]minutes:seconds.fraction. Linux may prefix
    # days with a dash. Decimal preserves the resolution of either form.
    day, separator, clock = value.partition("-")
    parts = (clock if separator else day).split(":")
    if not 2 <= len(parts) <= 3:
        raise ValueError("invalid process CPU clock")
    try:
        elapsed = Decimal(parts[-1]) + 60 * int(parts[-2])
        if len(parts) == 3:
            elapsed += 3600 * int(parts[-3])
        if separator:
            elapsed += 86400 * int(day)
        if not elapsed.is_finite() or elapsed < 0:
            raise ValueError("invalid process CPU clock")
        return int(elapsed * 1_000_000_000)
    except (InvalidOperation, OverflowError) as err:
        raise ValueError("invalid process CPU clock") from err


def _ps_process_records(live):
    selected = ",".join(map(str, live))
    output = subprocess.run(["ps", "-p", selected, "-o", "pid=", "-o", "time=", "-o", "rss="],
                            capture_output=True, text=True, timeout=_PROBE_TIMEOUT,
                            env={**os.environ, "LC_ALL": "C"})
    if output.returncode not in (0, 1) or (output.returncode == 1 and output.stderr.strip()):
        raise ValueError("ps could not sample the benchmark processes")
    records = []
    seen = set()
    for line in output.stdout.splitlines():
        pid_text, elapsed, rss_text = line.split()
        pid, rss = int(pid_text), int(rss_text)
        if pid in seen or pid not in live or rss < 0:
            raise ValueError("invalid process metrics row")
        target = live[pid]
        if target.process.poll() is None:
            records.append({"name": target.name, "role": target.role, "pid": pid,
                            "cpu_time_ns": _cpu_time_ns(elapsed), "rss_bytes": rss * 1024})
            seen.add(pid)
    return records


def _linux_process_records(live):
    ticks = os.sysconf("SC_CLK_TCK")
    pages = os.sysconf("SC_PAGE_SIZE")
    if ticks <= 0 or pages <= 0:
        raise ValueError("invalid Linux process clock or page size")
    records = []
    for pid, target in live.items():
        try:
            with (_PROC_ROOT / str(pid) / "stat").open("rb") as stream:
                raw = stream.read(_PROC_STAT_BYTES + 1)
        except (FileNotFoundError, ProcessLookupError):
            continue
        if target.process.poll() is not None:
            continue
        # comm is enclosed in parentheses and can itself contain spaces and
        # parentheses. The remaining stat fields start at field 3 (state).
        command, marker, fields = raw.rpartition(b") ")
        fields = fields.split()
        if len(raw) > _PROC_STAT_BYTES or not marker or not command.startswith(f"{pid} (".encode()) or len(fields) < 22:
            raise ValueError("invalid Linux process metrics row")
        user, system, rss = int(fields[11]), int(fields[12]), int(fields[21])
        if min(user, system, rss) < 0:
            raise ValueError("negative Linux process metrics")
        records.append({"name": target.name, "role": target.role, "pid": pid,
                        "cpu_time_ns": (user + system) * 1_000_000_000 // ticks, "rss_bytes": rss * pages})
    return records


def process_metrics(targets):
    live = {target.process.pid: target for target in targets if target.process.poll() is None}
    result = {}
    records = []
    if live:
        try:
            records = _ps_process_records(live)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            system = platform.system()
            if system == "Linux":
                records = _linux_process_records(live)
                result["sample_source"] = "linux_proc"
            elif system == "Darwin" and isinstance(error, (FileNotFoundError, PermissionError)):
                from darwin_process_metrics import SAMPLE_SOURCE, process_records

                records = process_records(live)
                result["sample_source"] = SAMPLE_SOURCE
            else:
                raise
    seen = {record["pid"] for record in records}
    return {**result, "processes": records, "missing": [target.name for target in targets if target.process.pid not in seen]}


def _sample(capture, kind, probe, name=None):
    row = {"kind": kind, "started_unix_ns": time.time_ns(), "started_monotonic_ns": time.monotonic_ns()}
    if name is not None:
        row["name"] = name
    try:
        row.update(probe())
    except (OSError, ValueError, HTTPException, subprocess.SubprocessError) as err:
        row["error"] = str(err)[:256]
    row["ended_monotonic_ns"] = time.monotonic_ns()
    row["ended_unix_ns"] = time.time_ns()
    capture.save(row)


def _collect(capture, marker, stop):
    try:
        capture.marker_ns = wait_for_workload_start(marker, stop)
    except (OSError, ValueError) as err:
        capture.issue = str(err)
        return
    due = {kind: time.monotonic() for kind in capture.periods_ms}
    while not stop.is_set() and not capture.exhausted:
        kind = min(due, key=due.__getitem__)
        if stop.wait(max(0, due[kind] - time.monotonic())):
            break
        if kind == "process":
            _sample(capture, kind, lambda: process_metrics(capture.targets))
        elif kind == "linux_io":
            _sample(capture, kind, lambda: linux_io.sample(capture.targets))
        else:
            for target in capture.targets:
                if stop.is_set() or capture.exhausted:
                    break
                if kind == "etcd" and target.role == "etcd":
                    _sample(capture, kind, lambda: fetch_etcd_metrics(target.endpoint), target.name)
                elif kind == "etcd_mapping" and target.role == "etcd":
                    _sample(capture, kind, lambda: darwin_etcd_mapping.sample(target), target.name)
                elif kind == "worker_runtime" and target.role == "worker":
                    _sample(capture, kind, lambda: fetch_worker_runtime_metrics(target.endpoint, target.name, target.open_endpoint), target.name)
        # After a slow probe, do not catch up with a burst of new requests.
        due[kind] = time.monotonic() + capture.periods_ms[kind] / 1000


@contextmanager
def collect_resources(marker, targets, etcd_ms, process_ms, *, linux_io_ms=0, worker_runtime_ms=0, etcd_mapping_ms=0):
    periods = {kind: value for kind, value in (("etcd", etcd_ms), ("process", process_ms),
                                               ("worker_runtime", worker_runtime_ms),
                                               ("etcd_mapping", etcd_mapping_ms)) if value}
    capture = ResourceCapture(periods, tuple(targets))
    if linux_io_ms:
        linux_io.validate_interval(linux_io_ms)
        capture.linux_io_capture = ResourceCapture({"linux_io": linux_io_ms}, capture.targets)
    stop = Event()
    # A slow etcd HTTP scrape must not block sampling Linux I/O counters.
    threads = [Thread(target=_collect, args=(item, marker, stop))
               for item in (capture, capture.linux_io_capture) if item is not None and item.periods_ms]
    for thread in threads:
        thread.start()
    try:
        yield capture
    finally:
        stop.set()
        for thread in threads:
            thread.join()


def _workload_samples(capture, report):
    start, end = (report.get(f"workload_{part}_unix_ns") for part in ("started", "ended"))
    workload = report.get("workload")
    elapsed = workload.get("elapsed_ns") if isinstance(workload, dict) else None
    issue = capture.issue
    if issue is None and (type(start) is not int or type(end) is not int or not 0 < start < end
                          or capture.marker_ns != start or end - start != elapsed):
        issue = "missing or inconsistent workload window"
    accepted = []
    if issue is None:
        for raw in capture.samples:
            row = json.loads(raw)
            if start <= row["started_unix_ns"] <= row["ended_unix_ns"] <= end:
                accepted.append((row, raw))
        if not accepted:
            issue = "no complete resource observations inside the workload window"
    return start, end, accepted, issue


def write_linux_io_observation(dest, capture, report, scenario):
    start, end, sampled, issue = _workload_samples(capture, report)
    coverage = dict.fromkeys(linux_io.SOURCES, 0)
    errors = 0
    for row, _ in sampled:
        if "error" in row:
            errors += 1
        else:
            for source in row["values"]:
                coverage[source] += 1
    if issue is None and not any(coverage.values()):
        issue = "no Linux I/O sources available inside the workload window"
    status = ("unavailable" if issue else "truncated" if capture.exhausted else
              "partial" if any(value != len(sampled) for value in coverage.values()) else "captured")
    observation = {
        "status": status, "profile": scenario, "scopes": linux_io.SOURCES,
        "interval_ms": capture.periods_ms["linux_io"], "workload_started_unix_ns": start,
        "workload_ended_unix_ns": end, "marker_unix_ns": capture.marker_ns, "coverage": coverage,
        "received": len(capture.samples), "in_window": len(sampled), "in_window_errors": errors,
        "memory_budget_exhausted": capture.exhausted,
    }
    if issue:
        observation["issue"] = issue
    if sampled:
        output = dest / linux_io.SAMPLES
        with output.open("w") as stream:
            stream.writelines(raw for _, raw in sampled)
        observation["file"] = output.name
    (dest / linux_io.OBSERVATION).write_text(json.dumps(observation, indent=2) + "\n")


def write_resource_observation(dest, capture, report, scenario, args):
    if capture.linux_io_capture is not None:
        write_linux_io_observation(dest, capture.linux_io_capture, report, scenario)
    if not capture.periods_ms:
        return
    start, end, accepted, issue = _workload_samples(capture, report)
    coverage = {kind: {} for kind in capture.periods_ms}
    for kind in ("etcd", "etcd_mapping"):
        if kind in coverage:
            coverage[kind] = {target.name: 0 for target in capture.targets if target.role == "etcd"}
    if "process" in coverage:
        coverage["process"] = {target.name: 0 for target in capture.targets}
    if "worker_runtime" in coverage:
        coverage["worker_runtime"] = {target.name: 0 for target in capture.targets if target.role == "worker"}
    for row, _ in accepted:
        if "error" in row:
            continue
        series = coverage[row["kind"]]
        if row["kind"] in ("etcd", "worker_runtime", "etcd_mapping"):
            series[row["name"]] += 1
        else:
            for process_sample in row["processes"]:
                series[process_sample["name"]] += 1
    errors = sum("error" in row for row, _ in accepted)
    missing = sum(len(row.get("missing", ())) for row, _ in accepted)
    counts = [count for series in coverage.values() for count in series.values()]
    if issue is None and not any(counts):
        issue = "no successful observations inside the workload window"
    if issue is not None:
        status = "unavailable"
    elif capture.exhausted:
        status = "truncated"
    elif errors or missing or any(not count for count in counts):
        status = "partial"
    else:
        status = "captured"
    evidence = {
        "status": status, "profile": scenario, "profiled_worker": args.profile_worker,
        "host": {"system": platform.system(), "release": platform.release(), "machine": platform.machine(),
                 "logical_cpus": os.cpu_count()},
        "process_limits": role_limits(args),
        "targets": [{"name": item.name, "role": item.role, "pid": item.process.pid, "endpoint": item.endpoint}
                    for item in capture.targets],
        "periods_ms": capture.periods_ms, "workload_started_unix_ns": start, "workload_ended_unix_ns": end,
        "marker_unix_ns": capture.marker_ns, "received": len(capture.samples),
        "in_window": len(accepted), "in_window_errors": errors, "missing_process_observations": missing,
        "coverage": coverage,
        "memory_budget_exhausted": capture.exhausted,
    }
    if issue:
        evidence["issue"] = issue
    if accepted:
        output = dest / "resource-samples.jsonl"
        with output.open("w") as stream:
            stream.writelines(raw for _, raw in accepted)
        evidence["file"] = output.name
    (dest / "resource-observation.json").write_text(json.dumps(evidence, indent=2) + "\n")
