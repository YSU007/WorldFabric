#!/usr/bin/env python3
"""Local Worker trace receiver and capacity-window phase diagnostic."""

import argparse
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import groupby
import json
from pathlib import Path
import re
import socket
from threading import BoundedSemaphore, Lock
import time


OPERATIONS = ("world.tick", "world.tick.sample", "world.tick.motion_batch")
INSTANCE = re.compile(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\Z")
MAX_BODY = 256 * 1024
MAX_CAPTURE = 64 * 1024 * 1024
MAX_SPANS = 250_000
MAX_ROW = 512
MAX_JSON = 4 * 1024 * 1024
MAX_TIME = (1 << 63) - 1


def sequence(value, limit, label):
    if not isinstance(value, list) or len(value) > limit:
        raise ValueError(f"invalid {label} list")
    return value


def object_value(value):
    if not isinstance(value, dict):
        raise ValueError("expected JSON object")
    return value


def timestamp(value):
    if isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,18}", value):
        value = int(value)
    if type(value) is not int or not 1 <= value <= MAX_TIME:
        raise ValueError("invalid timestamp")
    return value


def hex_id(value, length, *, optional=False):
    if optional and value == "":
        return value
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{%d}" % length, value) or int(value, 16) == 0:
        raise ValueError("invalid trace or span ID")
    return value


@dataclass(frozen=True)
class Span:
    instance: str
    name: str
    trace_id: str
    span_id: str
    parent_span_id: str
    start_unix_ns: int
    end_unix_ns: int
    error: bool

    def __post_init__(self):
        if not isinstance(self.instance, str) or not INSTANCE.fullmatch(self.instance) or int(self.instance.replace("-", ""), 16) == 0:
            raise ValueError("invalid service.instance.id")
        if self.name not in OPERATIONS or type(self.error) is not bool:
            raise ValueError("invalid Worker operation or error flag")
        hex_id(self.trace_id, 32)
        hex_id(self.span_id, 16)
        hex_id(self.parent_span_id, 16, optional=True)
        if (type(self.start_unix_ns) is not int or type(self.end_unix_ns) is not int or
                timestamp(self.start_unix_ns) > timestamp(self.end_unix_ns)):
            raise ValueError("span ends before it starts")


def extract_spans(payload):
    rows = []
    total = 0
    for batch in sequence(object_value(payload).get("resourceSpans"), 16, "resourceSpans"):
        batch = object_value(batch)
        resource = object_value(batch.get("resource"))
        identity = {}
        for attribute in sequence(resource.get("attributes"), 32, "attributes"):
            attribute = object_value(attribute)
            key = attribute.get("key")
            if key in ("service.name", "service.instance.id"):
                if key in identity:
                    raise ValueError("duplicate resource identity")
                identity[key] = object_value(attribute.get("value")).get("stringValue")
        for scope in sequence(batch.get("scopeSpans"), 32, "scopeSpans"):
            values = sequence(object_value(scope).get("spans"), 128, "spans")
            total += len(values)
            if total > 512:
                raise ValueError("too many spans in one export")
            if identity.get("service.name") != "worldd":
                continue
            for wire in values:
                wire = object_value(wire)
                if wire.get("name") not in OPERATIONS:
                    continue
                status = object_value(wire.get("status", {})).get("code", 0)
                if type(status) is not int or status not in (0, 1, 2):
                    raise ValueError("invalid span status code")
                rows.append(Span(identity.get("service.instance.id"), wire["name"], wire.get("traceId"),
                                 wire.get("spanId"), wire.get("parentSpanId", ""),
                                 timestamp(wire.get("startTimeUnixNano")), timestamp(wire.get("endTimeUnixNano")),
                                 status == 2))
    return rows, total


class Capture:
    def __init__(self, file, span_limit):
        self.file = file
        self.span_limit = span_limit
        self.lock = Lock()
        self.counters = Counter()

    def reject(self, reason):
        with self.lock:
            self.counters[reason] += 1

    def accept(self, rows, total):
        encoded = b"".join(json.dumps(asdict(row), separators=(",", ":")).encode("ascii") + b"\n" for row in rows)
        with self.lock:
            if (self.counters["rows"] + len(rows) > self.span_limit or
                    self.counters["bytes"] + len(encoded) > MAX_CAPTURE):
                self.counters["limit_requests"] += 1
                return False
            self.file.write(encoded)
            self.counters.update(requests=1, rows=len(rows), bytes=len(encoded), ignored=total - len(rows))
            return True


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_):
        pass

    def respond(self, status, body=b"{}"):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if status != 200:
            self.close_connection = True
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        capture = self.server.capture
        sizes = self.headers.get_all("Content-Length") or ()
        if self.path != "/v1/traces":
            capture.reject("invalid_requests")
            self.respond(404)
            return
        if (len(sizes) != 1 or not re.fullmatch(r"[1-9][0-9]{0,6}", sizes[0]) or
                self.headers.get("Transfer-Encoding") is not None or
                self.headers.get("Content-Encoding") is not None or
                self.headers.get_content_type() != "application/json"):
            capture.reject("invalid_requests")
            self.respond(400)
            return
        size = int(sizes[0])
        if size > MAX_BODY:
            capture.reject("oversized_requests")
            self.respond(413)
            return
        try:
            data = self.rfile.read(size)
            if len(data) != size:
                raise ValueError("incomplete export")
            rows, total = extract_spans(json.loads(data))
        except (ValueError, RecursionError, TimeoutError):
            capture.reject("invalid_requests")
            self.respond(400)
            return
        try:
            accepted = capture.accept(rows, total)
        except OSError:
            capture.reject("write_errors")
            self.respond(500)
            return
        self.respond(200 if accepted else 503)


class Server(ThreadingHTTPServer):
    request_queue_size = 32
    daemon_threads = False

    def __init__(self, capture, port):
        self.capture = capture
        self.connections = BoundedSemaphore(16)
        self.live = set()
        self.live_lock = Lock()
        super().__init__(("127.0.0.1", port), Handler)

    def get_request(self):
        connection, address = super().get_request()
        connection.settimeout(1.0)
        return connection, address

    def process_request(self, request, address):
        if not self.connections.acquire(blocking=False):
            self.capture.reject("busy_connections")
            self.shutdown_request(request)
            return
        with self.live_lock:
            self.live.add(request)
        try:
            super().process_request(request, address)
        except BaseException:
            self.finish(request)
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.finish(request)

    def finish(self, request):
        with self.live_lock:
            self.live.discard(request)
        self.connections.release()

    def server_close(self):
        with self.live_lock:
            connections = list(self.live)
        for connection in connections:
            try:
                connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        super().server_close()

    def handle_error(self, request, client_address):
        self.capture.reject("connection_errors")


def receive(args):
    args.output.mkdir(mode=0o700)
    with (args.output / "spans.jsonl").open("xb") as rows:
        capture = Capture(rows, args.max_spans)
        with Server(capture, args.port) as server:
            endpoint = f"http://127.0.0.1:{server.server_port}/v1/traces"
            (args.output / "endpoint.txt").write_text(endpoint + "\n")
            print(endpoint, flush=True)
            server.timeout = 0.2
            end = time.monotonic() + args.seconds
            try:
                while time.monotonic() < end:
                    server.handle_request()
            except KeyboardInterrupt:
                pass
    summary = {"schema": 1, "endpoint": endpoint, "max_spans": args.max_spans, **capture.counters}
    (args.output / "capture.json").write_text(json.dumps(summary, indent=2) + "\n")


def bounded_json(path):
    with path.open("rb") as data:
        raw = data.read(MAX_JSON + 1)
    if len(raw) > MAX_JSON:
        raise ValueError("report exceeds the size limit")
    return object_value(json.loads(raw))


def load_spans(path):
    rows = {}
    duplicates = 0
    if path.stat().st_size > MAX_CAPTURE:
        raise ValueError("capture exceeds the byte limit")
    with path.open("rb") as data:
        for i in range(MAX_SPANS + 1):
            raw = data.readline(MAX_ROW + 1)
            if not raw:
                break
            if i == MAX_SPANS or len(raw) > MAX_ROW or not raw.endswith(b"\n"):
                raise ValueError("capture exceeds bounds or has an incomplete row")
            span = Span(**object_value(json.loads(raw)))
            key = span.instance, span.trace_id, span.span_id
            if key in rows:
                if span != rows[key]:
                    raise ValueError("conflicting data for the same span")
                duplicates += 1
            rows[key] = span
    return rows, duplicates


def near_start_counts(spans, radius):
    starts = sorted((row.start_unix_ns, row.instance) for row in spans)
    left = right = with_peer = total = 0
    counts = Counter()
    for start, worker in starts:
        while right < len(starts) and starts[right][0] <= start + radius:
            counts[starts[right][1]] += 1
            right += 1
        while starts[left][0] < start - radius:
            counts[starts[left][1]] -= 1
            left += 1
        peers = right - left - counts[worker]
        with_peer += peers > 0
        total += peers
    return with_peer, total // 2


def interval_overlap(spans):
    edges = []
    for row in spans:
        if row.start_unix_ns < row.end_unix_ns:
            edges.append((row.start_unix_ns, row.instance, 1))
            edges.append((row.end_unix_ns, row.instance, -1))
    counts = Counter()
    before = total = overlap = peak = 0
    for stamp, group in groupby(sorted(edges), key=lambda edge: edge[0]):
        concurrent = len(counts)
        elapsed = stamp - before
        if elapsed and concurrent:
            total += elapsed * concurrent
            overlap += elapsed if concurrent >= 2 else 0
            peak = max(peak, concurrent)
        for _, worker, delta in group:
            counts[worker] += delta
            if not counts[worker]:
                del counts[worker]
        before = stamp
    return peak, overlap, total


def describe(spans, start, period, bin_width, radius):
    bins = (period + bin_width - 1) // bin_width
    phase = defaultdict(lambda: [0] * bins)
    errors = Counter()
    for span in spans:
        phase[span.instance][((span.start_unix_ns - start) % period) // bin_width] += 1
        errors[span.instance] += span.error
    with_peer, pairs = near_start_counts(spans, radius)
    peak, overlap, total = interval_overlap(spans)
    return {
        "spans": len(spans),
        "span_errors": sum(errors.values()),
        "workers": {worker: {"starts": sum(counts), "errors": errors[worker], "phase_bin_counts": counts}
                    for worker, counts in sorted(phase.items())},
        "starts_with_cross_worker_peer": with_peer,
        "cross_worker_near_start_pairs": pairs,
        "peak_concurrent_workers": peak,
        "cross_worker_overlap_ns": overlap,
        "active_worker_ns": total,
    }


def summarize(capture_path, report_path, expected_period, bin_width, radius):
    report = bounded_json(report_path)
    start = timestamp(report.get("workload_started_unix_ns"))
    end = timestamp(report.get("workload_ended_unix_ns"))
    period = timestamp(report.get("tick_interval_ns"))
    expected_workers = report.get("world_nodes")
    if (end <= start or type(expected_workers) is not int or not 1 <= expected_workers <= 256 or
            (expected_period is not None and expected_period != period)):
        raise ValueError("invalid workload window, Worker count, or tick interval mismatch")
    if not 0 < bin_width <= period or (period + bin_width - 1) // bin_width > 512 or not 0 <= radius < period:
        raise ValueError("invalid phase bin width or near-start tolerance")

    status = bounded_json(capture_path / "capture.json")
    if status.get("schema") != 1:
        raise ValueError("unsupported capture schema")
    rows, duplicates = load_spans(capture_path / "spans.jsonl")
    if len(rows) + duplicates != status.get("rows", 0):
        raise ValueError("capture file does not match recorded row count")
    relevant = {key for key, row in rows.items() if start <= row.start_unix_ns and row.end_unix_ns <= end}
    roots = {key: rows[key] for key in relevant if rows[key].name == OPERATIONS[0] and not rows[key].parent_span_id}
    selected = {name: [] for name in OPERATIONS}
    selected[OPERATIONS[0]].extend(roots.values())
    seen = set()
    unbound = 0
    for key in relevant:
        row = rows[key]
        if row.name == OPERATIONS[0]:
            continue
        root_key = row.instance, row.trace_id, row.parent_span_id
        root = roots.get(root_key)
        if root is None or row.start_unix_ns < root.start_unix_ns or row.end_unix_ns > root.end_unix_ns:
            unbound += 1
            continue
        if (root_key, row.name) in seen:
            raise ValueError("a tick root has two spans for the same stage")
        seen.add((root_key, row.name))
        selected[row.name].append(row)
    if not roots:
        raise ValueError("capacity window contains no captured Worker tick roots")
    workers = len({row.instance for row in roots.values()})
    issues = []
    if workers != expected_workers:
        issues.append("tick_worker_instance_count_differs_from_capacity_report")
    if any(len(selected[name]) != len(roots) for name in OPERATIONS[1:]):
        issues.append("some_tick_roots_lack_stage_spans")
    if any(status.get(key, 0) for key in ("invalid_requests", "oversized_requests", "limit_requests",
                                         "write_errors", "busy_connections", "connection_errors")):
        issues.append("receiver_dropped_or_rejected_requests")
    return {
        "schema": 1,
        "workload_started_unix_ns": start,
        "workload_ended_unix_ns": end,
        "expected_workers": expected_workers,
        "observed_tick_instances": workers,
        "period_ns": period,
        "phase_bin_width_ns": bin_width,
        "cross_worker_near_start_tolerance_ns": radius,
        "unbound_stage_spans_in_window": unbound,
        "duplicate_captured_spans": duplicates,
        "issues": issues,
        "operations": {name: describe(rows, start, period, bin_width, radius) for name, rows in selected.items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    capture = commands.add_parser("receive")
    capture.add_argument("--output", required=True, type=Path)
    capture.add_argument("--port", type=int, default=0)
    capture.add_argument("--seconds", type=int, default=300)
    capture.add_argument("--max-spans", type=int, default=100_000)
    summary = commands.add_parser("summarize")
    summary.add_argument("--capture", required=True, type=Path)
    summary.add_argument("--report", required=True, type=Path)
    summary.add_argument("--period-ns", type=int)
    summary.add_argument("--bin-ns", type=int, default=5_000_000)
    summary.add_argument("--near-ns", type=int, default=2_000_000)
    args = parser.parse_args()
    try:
        if args.command == "receive":
            if not 0 <= args.port <= 65535 or not 1 <= args.max_spans <= MAX_SPANS or not 1 <= args.seconds <= 1800:
                raise ValueError("invalid port, capture duration, or span limit")
            receive(args)
        else:
            print(json.dumps(summarize(args.capture, args.report, args.period_ns, args.bin_ns, args.near_ns), indent=2))
    except (OSError, TypeError, ValueError) as err:
        parser.exit(1, f"phase probe: {err}\n")


if __name__ == "__main__":
    main()
