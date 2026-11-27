"""Capture one loopback Worker CPU profile during the official workload."""

from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass, field
import gzip
from http.client import HTTPConnection, HTTPException
import io
import json
import socket
from threading import Event, Thread, Timer
import time
import zlib


PROFILE_DEFAULT_SECONDS = 5
PROFILE_MAX_SECONDS = 30
_PROFILE_MAX_BYTES = 16 << 20
_PROFILE_MAX_DECODED_BYTES = 64 << 20
_PROFILE_REQUEST_GRACE = 3
_NS_PER_SECOND = 1_000_000_000


@dataclass
class _Capture:
    worker: int
    seconds: int
    marker_ns: int | None = None
    request_start_ns: int | None = None
    request_end_ns: int | None = None
    request_duration_ns: int | None = None
    error: str | None = None
    payload: bytes = field(default=b"", repr=False)


def wait_for_workload_start(marker, stop):
    while not stop.is_set():
        try:
            with marker.open("rb") as source:
                raw = source.read(64)
        except FileNotFoundError:
            raw = b""
        # The bot opens the marker exclusively after setup. It may be visible
        # a few microseconds before the timestamp has been written.
        if raw.endswith(b"\n"):
            if not raw[:-1].isdigit() or not 0 < int(raw) < 2**63:
                raise ValueError("invalid bot workload start marker")
            return int(raw)
        if len(raw) == 64:
            raise ValueError("invalid bot workload start marker")
        stop.wait(0.01)
    raise ValueError("bot workload start marker was not observed")


def _abort_socket(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


def _fetch_cpu_profile(address, seconds):
    host, port = address.rsplit(":", 1)
    if host != "127.0.0.1":
        raise ValueError("Worker CPU profiling requires a loopback diagnostics address")
    deadline = time.monotonic() + seconds + _PROFILE_REQUEST_GRACE
    with closing(HTTPConnection(host, int(port), timeout=_PROFILE_REQUEST_GRACE)) as connection:
        connection.connect()
        sock = connection.sock
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Worker CPU profile request exceeded its deadline")
        sock.settimeout(remaining)
        watchdog = Timer(remaining, _abort_socket, args=(sock,))
        watchdog.start()
        try:
            connection.request("GET", f"/debug/pprof/profile?seconds={seconds}", headers={"Connection": "close"})
            with closing(connection.getresponse()) as response:
                if response.status != 200 or response.getheader("Content-Type") != "application/octet-stream":
                    raise ValueError(f"unexpected Worker CPU profile HTTP response ({response.status})")
                expected = response.length
                payload = response.read(_PROFILE_MAX_BYTES + 1)
                if expected is not None and expected != len(payload) and len(payload) <= _PROFILE_MAX_BYTES:
                    raise ValueError("truncated Worker CPU profile response")
        finally:
            watchdog.cancel()
            watchdog.join()
    if time.monotonic() > deadline:
        raise TimeoutError("Worker CPU profile request exceeded its deadline")
    if len(payload) > _PROFILE_MAX_BYTES:
        raise ValueError("Worker CPU profile exceeded the response limit")
    if len(payload) < 18 or not payload.startswith(b"\x1f\x8b"):
        raise ValueError("invalid Worker CPU profile payload")
    return payload


def _capture_cpu_profile(capture, address, marker, stop):
    try:
        capture.marker_ns = wait_for_workload_start(marker, stop)
        capture.request_start_ns = time.time_ns()
        started = time.monotonic_ns()
        try:
            capture.payload = _fetch_cpu_profile(address, capture.seconds)
        finally:
            capture.request_end_ns = time.time_ns()
            capture.request_duration_ns = time.monotonic_ns() - started
    except (OSError, ValueError, HTTPException) as err:
        capture.error = str(err)


@contextmanager
def capture_worker_cpu(worker, address, seconds, marker):
    capture = _Capture(worker, seconds)
    stop = Event()
    thread = Thread(target=_capture_cpu_profile, args=(capture, address, marker, stop))
    thread.start()
    try:
        yield capture
    finally:
        stop.set()
        thread.join()


def _validate_window(capture, report):
    if capture.error is not None:
        return capture.error
    start = report.get("workload_started_unix_ns")
    end = report.get("workload_ended_unix_ns")
    workload = report.get("workload")
    elapsed = workload.get("elapsed_ns") if isinstance(workload, dict) else None
    rounds = report.get("rounds_completed")
    if (type(start) is not int or type(end) is not int or type(elapsed) is not int or
            type(rounds) is not int or rounds <= 0 or not 0 < start < end or end - start != elapsed):
        return "bot workload window is unavailable or inconsistent"
    if capture.marker_ns != start:
        return "bot workload start marker disagrees with the report"
    if (capture.request_start_ns is None or capture.request_end_ns is None or
            not start <= capture.request_start_ns < capture.request_end_ns <= end):
        return "Worker CPU profile request is outside the bot workload window"
    if capture.request_duration_ns is None or capture.request_duration_ns < capture.seconds * _NS_PER_SECOND:
        return "Worker CPU profile response ended before the requested duration"
    return None


def _validate_profile(payload):
    size = 0
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(payload)) as decoded:
            while chunk := decoded.read(64 << 10):
                size += len(chunk)
                if size > _PROFILE_MAX_DECODED_BYTES:
                    return "decoded Worker CPU profile exceeded the size limit"
    except (EOFError, OSError, zlib.error):
        return "invalid gzip Worker CPU profile"
    return None if size else "empty Worker CPU profile"


def write_worker_profile(dest, capture, report):
    issue = _validate_window(capture, report)
    if issue is None:
        issue = _validate_profile(capture.payload)
    stem = f"worker-{capture.worker}-cpu"
    evidence = {
        "status": "captured" if issue is None else "unavailable",
        "worker": capture.worker,
        "requested_seconds": capture.seconds,
        "workload_started_unix_ns": report.get("workload_started_unix_ns"),
        "workload_ended_unix_ns": report.get("workload_ended_unix_ns"),
        "marker_unix_ns": capture.marker_ns,
        "request_started_unix_ns": capture.request_start_ns,
        "request_ended_unix_ns": capture.request_end_ns,
        "request_elapsed_ns": capture.request_duration_ns,
    }
    if issue is not None:
        evidence["issue"] = issue
    else:
        path = dest / f"{stem}.pprof"
        partial = dest / f".{stem}.tmp"
        try:
            with partial.open("xb") as target:
                target.write(capture.payload)
            partial.replace(path)
        finally:
            partial.unlink(missing_ok=True)
        evidence.update(file=path.name, bytes=len(capture.payload))
    try:
        (dest / f"{stem}-profile.json").write_text(json.dumps(evidence, indent=2) + "\n")
    except OSError:
        if issue is None:
            path.unlink(missing_ok=True)
        raise
    return issue
