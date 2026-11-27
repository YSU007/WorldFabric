#!/usr/bin/env python3
"""Run repeatable game workloads on independent loopback worker processes."""

from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import json
import math
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
from threading import Event, Thread
import time
from urllib.error import URLError
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]


def addresses(count):
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [f"127.0.0.1:{listener.getsockname()[1]}" for listener in listeners]


@contextmanager
def process(command, log_file):
    with log_file.open("w") as log:
        service = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        try:
            yield service
        finally:
            if service.poll() is None:
                service.terminate()
                try:
                    service.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    service.kill()
                    service.wait()


def wait_ready(checks):
    deadline = time.monotonic() + 25
    pending = list(checks)
    while pending:
        for service, address in pending[:]:
            if service.poll() is not None:
                raise RuntimeError(f"process exited before readiness ({address})")
            try:
                with urlopen(address, timeout=0.4) as response:
                    if response.status == 200:
                        pending.remove((service, address))
            except (URLError, TimeoutError):
                continue
        if time.monotonic() >= deadline:
            addresses_waiting = ", ".join(address for _, address in pending)
            raise RuntimeError(f"readiness timeout: {addresses_waiting}")
        if pending:
            time.sleep(0.05)


def mesh_config(count, scenario, args):
    def point(x, y):
        return {"X": x, "Y": y}

    def bounds(left, right):
        return {"Min": point(left, 0), "Max": point(right, args.world_size)}

    assignments = [
        {"node": f"node-{i}", "cell": f"cell-{i}",
         "bounds": bounds(args.world_size * i / count, args.world_size * (i + 1) / count)}
        for i in range(count)
    ]
    return {
        "world": "capacity", "space": "overworld", "bounds": bounds(0, args.world_size),
        "assignments": assignments, "chunk_size": args.chunk_size, "index_size": args.chunk_size,
        "tick_interval": round(1_000_000_000 / args.tick_hz), "event_limit": 256,
        "history_limit": 256, "cache_limit": 512, "cache_max_age": 150_000_000,
        "simulation_mode": "event" if scenario == "slg" else "hybrid",
        "secret": secrets.token_urlsafe(32), "client_token": secrets.token_urlsafe(32),
    }


def sample_metrics(dest, node_addresses, label):
    for i, address in enumerate(node_addresses):
        with urlopen("http://" + address + "/metrics", timeout=4) as response:
            (dest / f"worker-{i}-{label}.prom").write_bytes(response.read(2 << 20))


_ATTEMPTS = "dwe_world_ticks_total"
_FAILURES = "dwe_world_tick_failures_total"
_MIN_GATE_COVERAGE = 0.8


def tick_counters(body):
    counters = {}
    for line in body.decode().splitlines():
        fields = line.split()
        if fields and fields[0] in (_ATTEMPTS, _FAILURES):
            if len(fields) != 2 or fields[0] in counters:
                raise ValueError("invalid Worker Tick series")
            counters[fields[0]] = int(fields[1])
    if len(counters) != 2 or not 0 <= counters[_FAILURES] <= counters[_ATTEMPTS]:
        raise ValueError("invalid Worker Tick counters")
    return counters[_ATTEMPTS], counters[_FAILURES]


def _sample(stream, addresses, interval, stop):
    while not stop.is_set():
        started = time.monotonic()
        for worker, address in enumerate(addresses):
            if stop.is_set():
                return
            row = {
                "worker": f"node-{worker}",
                "started_unix_ns": time.time_ns(),
                "started_monotonic_ns": time.monotonic_ns(),
            }
            try:
                with urlopen("http://" + address + "/metrics", timeout=1) as response:
                    row["attempts"], row["failures"] = tick_counters(response.read(2 << 20))
            except (OSError, ValueError) as err:
                row["error"] = str(err)
            row["ended_monotonic_ns"] = time.monotonic_ns()
            row["ended_unix_ns"] = time.time_ns()
            stream.write(json.dumps(row) + "\n")
        stream.flush()
        stop.wait(max(0, interval - (time.monotonic() - started)))


@contextmanager
def collect_worker_ticks(path, addresses, interval_ms):
    stop = Event()
    with path.open("w") as stream:
        thread = Thread(target=_sample, args=(stream, addresses, interval_ms / 1000, stop))
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()


@dataclass
class _WorkerWindow:
    samples: int = 0
    scrape_errors: int = 0
    first: tuple | None = None
    last: tuple | None = None
    max_sample_gap_ns: int = 0
    issue: str = ""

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
        return {
            **result,
            "status": "measured",
            "covered_ns": elapsed,
            "coverage": elapsed / duration,
            "max_sample_gap_ns": self.max_sample_gap_ns,
            "attempts": attempts,
            "failures": failures,
            "successes": successes,
            "attempt_hz": attempts * 1_000_000_000 / elapsed,
            "success_hz": successes * 1_000_000_000 / elapsed,
        }


def summarize_worker_ticks(rows, report, workers):
    start, end = (report.get(name, 0) for name in ("workload_started_unix_ns", "workload_ended_unix_ns"))
    duration = end - start if start > 0 else 0
    elapsed = report.get("workload", {}).get("elapsed_ns")
    if duration != elapsed:
        duration = 0
    windows = {f"node-{i}": _WorkerWindow() for i in range(workers)}
    if duration > 0:
        for row in rows:
            if start <= row["started_unix_ns"] <= row["ended_unix_ns"] <= end:
                windows[row["worker"]].add(row)
    return {
        "workload_started_unix_ns": start,
        "workload_ended_unix_ns": end,
        "workload_ns": duration,
        "workers": {worker: window.report(duration) for worker, window in windows.items()},
    }


def check_worker_tick_gate(summary, min_hz):
    failures = []
    for worker, result in summary["workers"].items():
        if result["status"] != "measured":
            failures.append(f"{worker}: {result['issue']}")
        elif result["coverage"] < _MIN_GATE_COVERAGE or result["scrape_errors"]:
            failures.append(f"{worker}: coverage {result['coverage']:.1%}, {result['scrape_errors']} scrape errors")
        elif result["success_hz"] < min_hz:
            failures.append(f"{worker}: {result['success_hz']:.3f} successful Tick Hz below {min_hz:g}")
    return {"min_success_hz": min_hz, "min_coverage": _MIN_GATE_COVERAGE, "failures": failures}


def run_case(args, scenario, workers, binaries):
    name = f"{scenario}-{workers}"
    dest = args.output / name
    dest.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="dwe-capacity-") as data_dir, ExitStack() as services:
        client, peer, *worker_ports = addresses(2 + 2 * workers)
        clients, diagnostics = worker_ports[:workers], worker_ports[workers:]
        endpoint, peer_endpoint = "http://" + client, "http://" + peer
        config = Path(data_dir) / "mesh.json"
        settings = mesh_config(workers, scenario, args)
        settings["store_endpoints"] = [endpoint]
        if args.scoped_work_index:
            settings["scoped_work_index"] = True
        config.write_text(json.dumps(settings))
        config.chmod(0o600)
        store = services.enter_context(process([
            binaries["etcd"], "--name", "capacity", "--data-dir", str(Path(data_dir) / "etcd"),
            "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
            "--listen-peer-urls", peer_endpoint, "--initial-advertise-peer-urls", peer_endpoint,
            "--initial-cluster", "capacity=" + peer_endpoint, "--enable-grpc-gateway=true",
        ], dest / "etcd.log"))
        wait_ready([(store, endpoint + "/readyz")])
        checks = []
        for i, (address, ops) in enumerate(zip(clients, diagnostics)):
            service = services.enter_context(process([
                binaries["worldd"], "-mesh", str(config), "-node", f"node-{i}",
                "-listen", address, "-advertise", "http://" + address, "-store", endpoint,
                "-ops-listen", ops,
            ], dest / f"worker-{i}.log"))
            checks.append((service, "http://" + address + "/readyz"))
        wait_ready(checks)
        sample_metrics(dest, diagnostics, "before")
        distribution = args.mmo_distribution if scenario == "mmo" else args.slg_distribution
        bot = [
            binaries["bot"], "-scenario", scenario, "-distribution", distribution,
            "-entities", str(args.entities), "-observers", str(args.observers),
            "-movers", str(args.movers), "-seed", str(args.seed),
            "-mesh", str(config), "-worlds", ",".join("http://" + value for value in clients),
        ]
        if args.samples is None:
            bot.extend(("-duration", args.duration))
        else:
            bot.extend(("-samples", str(args.samples)))
        if args.batch_aoi:
            bot.append("-batch-aoi")
        if scenario == "mmo":
            bot.extend(("-parallelism", str(args.parallelism)))
            if args.aoi_limit > 0:
                bot.extend(("-aoi-limit", str(args.aoi_limit)))
            if args.npc_patrol:
                bot.append("-npc-patrol")
        raw_ticks = dest / "worker-ticks.jsonl"
        with ExitStack() as capture:
            if args.tick_sample_ms:
                capture.enter_context(collect_worker_ticks(raw_ticks, diagnostics, args.tick_sample_ms))
            result = capture.enter_context((dest / "report.json").open("w"))
            log = capture.enter_context((dest / "bot.log").open("w"))
            completed = subprocess.run(bot, cwd=ROOT, stdout=result, stderr=log, timeout=args.timeout)
        sample_metrics(dest, diagnostics, "after")
        gate_failures = []
        try:
            report = json.loads((dest / "report.json").read_text())
        except ValueError:
            if completed.returncode != 0:
                raise RuntimeError(f"bot exited with status {completed.returncode}, see {dest / 'bot.log'}") from None
            raise
        if args.tick_sample_ms:
            with raw_ticks.open() as samples:
                summary = summarize_worker_ticks((json.loads(line) for line in samples), report, workers)
            summary["sample_interval_ms"] = args.tick_sample_ms
            if args.min_worker_tick_hz is not None:
                gate = check_worker_tick_gate(summary, args.min_worker_tick_hz)
                gate_failures = gate["failures"]
                summary["gate"] = gate
            (dest / "worker-cadence.json").write_text(json.dumps(summary, indent=2) + "\n")
        if completed.returncode != 0:
            raise RuntimeError(f"bot exited with status {completed.returncode}, see {dest / 'bot.log'}")
        if gate_failures:
            raise RuntimeError(f"Worker Tick gate failed ({', '.join(gate_failures)}), see {dest / 'worker-cadence.json'}")
        print(f"{name}: {dest / 'report.json'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for reports and logs")
    parser.add_argument("--workers", type=int, choices=(1, 2, 4, 8), nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--scenarios", choices=("mmo", "slg"), nargs="+", default=["mmo", "slg"])
    parser.add_argument("--entities", type=int, default=64)
    parser.add_argument("--observers", type=int, default=8)
    parser.add_argument("--movers", type=int, default=8)
    schedule = parser.add_mutually_exclusive_group()
    schedule.add_argument("--duration", help="paced workload duration (default 3s)")
    schedule.add_argument("--samples", type=int, help="number of paced mesh rounds")
    parser.add_argument("--batch-aoi", action="store_true", help="share one AOI snapshot per round")
    parser.add_argument("--aoi-limit", type=int, default=0, help="maximum authorized entities per MMO observer")
    parser.add_argument("--parallelism", type=int, default=1, help="maximum concurrent MMO inputs or observations per phase (1–256)")
    parser.add_argument("--npc-patrol", action="store_true", help="enable patrol for background MMO NPCs")
    parser.add_argument("--scoped-work-index", action="store_true", help="read durable tick records by Worker ownership")
    parser.add_argument("--world-size", type=int, default=4096)
    parser.add_argument("--chunk-size", type=int, default=16)
    parser.add_argument("--tick-hz", type=int, default=20)
    parser.add_argument("--tick-sample-ms", type=int, default=0, help="Worker Tick counter scrape interval (100–60000 ms, 0 disables)")
    parser.add_argument("--min-worker-tick-hz", type=float, help="minimum measured successful Tick Hz per Worker (requires sampling)")
    parser.add_argument("--mmo-distribution", default="walk")
    parser.add_argument("--slg-distribution", default="pan")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--timeout", type=int, default=180, help="maximum seconds per bot process")
    args = parser.parse_args()
    if args.duration is None:
        args.duration = "3s"
    if args.tick_sample_ms != 0 and not 100 <= args.tick_sample_ms <= 60000:
        parser.error("tick-sample-ms must be 0 or between 100 and 60000")
    if args.min_worker_tick_hz is not None and (
        not args.tick_sample_ms or not math.isfinite(args.min_worker_tick_hz) or args.min_worker_tick_hz <= 0
    ):
        parser.error("min-worker-tick-hz requires Tick sampling and a finite positive frequency")
    if args.samples is not None and args.samples < 1:
        parser.error("samples must be positive")
    if args.aoi_limit < 0:
        parser.error("aoi-limit must be nonnegative")
    if not 1 <= args.parallelism <= 256:
        parser.error("parallelism must be between 1 and 256")
    if "mmo" not in args.scenarios and (args.aoi_limit > 0 or args.npc_patrol or args.parallelism > 1):
        parser.error("aoi-limit, npc-patrol and parallelism above 1 require an MMO scenario")
    if min(args.entities, args.observers, args.world_size, args.chunk_size, args.timeout) < 1 or not 1 <= args.tick_hz <= 1000:
        parser.error("entities, observers, sizes and timeout must be positive and tick-hz must be 1–1000")
    if args.movers < 0 or args.movers > args.entities:
        parser.error("movers must be between zero and entities")
    if args.world_size % (args.chunk_size * max(args.workers)):
        parser.error("worker stripes must contain whole chunks")
    if len(set(args.workers)) != len(args.workers) or len(set(args.scenarios)) != len(args.scenarios):
        parser.error("repeat trials with separate output directories")
    etcd = shutil.which("etcd")
    if not etcd:
        parser.error("etcd binary is required on PATH")
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    failures = []
    with tempfile.TemporaryDirectory(prefix="dwe-capacity-bin-") as binary_dir:
        binaries = {"etcd": etcd}
        for command in ("worldd", "bot"):
            path = str(Path(binary_dir) / command)
            subprocess.run(["go", "build", "-trimpath", "-o", path, f"./cmd/{command}"], cwd=ROOT, check=True)
            binaries[command] = path
        for scenario in args.scenarios:
            for count in args.workers:
                try:
                    run_case(args, scenario, count, binaries)
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as err:
                    failures.append(f"{scenario}-{count}: {err}")
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    main()
