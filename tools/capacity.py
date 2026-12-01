#!/usr/bin/env python3
"""Run repeatable game workloads on independent loopback worker processes."""

from __future__ import annotations

import argparse
from contextlib import ExitStack, contextmanager
import json
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.error import URLError
from urllib.request import urlopen

import etcd_compaction
from capacity_resources import (
    ResourceTarget, add_resource_arguments, collect_resources, role_env_options, role_limits,
    validate_resource_arguments, write_resource_observation,
)
from metrics_http import LoopbackMetrics
from motion_policy import TICK_VELOCITY_WAIT_FIELD, add_tick_velocity_wait_argument, tick_velocity_max_wait_ns
from workload_schedule import summarize_bot_schedule
from worker_cadence import (
    METRICS_RESPONSE_LIMIT, add_tick_arguments, collect_worker_ticks, validate_tick_arguments, write_worker_cadence,
)
from worker_profile import PROFILE_DEFAULT_SECONDS, PROFILE_MAX_SECONDS, capture_worker_cpu, write_worker_profile


ROOT = Path(__file__).resolve().parents[1]
NANOSECONDS_PER_MILLISECOND = 1_000_000
MAX_HYBRID_EVENT_MS = ((1 << 63) - 1) // NANOSECONDS_PER_MILLISECOND
T_EDGE_BOUNDS = (
    (0, 0, 1024, 2048), (0, 2048, 1024, 4096),
    (1024, 0, 1536, 4096), (1536, 0, 2048, 4096),
    (2048, 0, 2560, 4096), (2560, 0, 3072, 4096),
    (3072, 0, 4096, 2048), (3072, 2048, 4096, 4096),
)


def addresses(count):
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [f"127.0.0.1:{listener.getsockname()[1]}" for listener in listeners]


@contextmanager
def process(command, log_file, *, env=None):
    with log_file.open("w") as log:
        service = subprocess.Popen(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, env=env)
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


def wait_sampled_bot(child, timeout, *, check=None):
    try:
        if check is not None:
            deadline = time.monotonic() + timeout
            while child.poll() is None:
                check()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise subprocess.TimeoutExpired(child.args, timeout)
                try:
                    return child.wait(timeout=min(0.5, remaining)), False
                except subprocess.TimeoutExpired:
                    continue
            check()
            return child.returncode, False
        return child.wait(timeout=timeout), False
    except subprocess.TimeoutExpired:
        # Bot handles TERM by cancelling the active phase and writing its
        # partial JSON report. Preserve that report without passing the gate.
        child.terminate()
        try:
            return child.wait(timeout=5), True
        except subprocess.TimeoutExpired:
            child.kill()
            return child.wait(), True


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


def hybrid_event_interval_ns(interval_ms):
    if interval_ms is None:
        return None
    if type(interval_ms) is not int or not 1 <= interval_ms <= MAX_HYBRID_EVENT_MS:
        raise ValueError(f"--hybrid-event-ms must be an integer between 1 and {MAX_HYBRID_EVENT_MS}")
    return interval_ms * NANOSECONDS_PER_MILLISECOND


def is_standard_cross_10k(args):
    return (args.scenarios == ["mmo"] and args.workers == [8] and args.etcd_members == 3 and args.entities == 10_000 and
            args.observers == args.movers == 1_000 and args.mmo_distribution == "cross-all")


def is_fixed_walk_compaction_trial(args, *, compaction_sleep_5ms=False):
    if not (args.scenarios == ["mmo"] and args.workers == [8] and args.etcd_members == 3 and
            args.observers == args.movers and args.mmo_distribution == "walk" and args.batch_aoi and
            args.sticky_motion_page_wire_v2 and args.tick_hz == 20 and args.round_interval == "5s" and
            args.etcd_retention_seconds == 30 and args.etcd_wal_root is not None):
        return False
    if compaction_sleep_5ms:
        return (args.mmo_t_edge_layout and args.etcd_compaction_sleep_ms == 5 and
                (args.entities, args.movers, args.duration, args.etcd_compaction_batch_limit) in (
                    (128, 16, "15s", None), (100_000, 10_000, "600s", 1500)))
    return (args.entities == 100_000 and args.movers in (5_000, 10_000) and args.duration == "600s" and
            args.etcd_compaction_batch_limit is not None and args.etcd_compaction_sleep_ms is None)


def validate_motion_page_arguments(args):
    if getattr(args, "sticky_motion_base_hints", False) and not (args.sticky_motion_pages and args.sticky_motion_marker_delta):
        raise ValueError("--sticky-motion-base-hints requires --sticky-motion-pages and --sticky-motion-marker-delta")
    if getattr(args, "sticky_motion_compact_read_fusion", False) and not getattr(args, "sticky_motion_base_hints", False):
        raise ValueError("--sticky-motion-compact-read-fusion requires --sticky-motion-base-hints")
    if getattr(args, "sticky_motion_prelock_read", False) and not (args.sticky_motion_pages and args.sticky_motion_marker_delta):
        raise ValueError("--sticky-motion-prelock-read requires --sticky-motion-pages and --sticky-motion-marker-delta")
    page_guards = getattr(args, "sticky_motion_page_guards", False)
    if getattr(args, "sticky_motion_page_wire_v2", False) and not page_guards:
        raise ValueError("--sticky-motion-page-wire-v2 requires --sticky-motion-page-guards")
    if getattr(args, "sticky_motion_large_page_guard_batch", False) and not getattr(args, "sticky_motion_page_wire_v2", False):
        raise ValueError("--sticky-motion-large-page-guard-batch requires --sticky-motion-page-wire-v2")
    if getattr(args, "sticky_motion_guarded_overlay_prune", False) and not getattr(args, "sticky_motion_page_wire_v2", False):
        raise ValueError("--sticky-motion-guarded-overlay-prune requires --sticky-motion-page-wire-v2")
    if getattr(args, "sticky_motion_wide_pages", False) and not getattr(args, "sticky_motion_large_page_guard_batch", False):
        raise ValueError("--sticky-motion-wide-pages requires --sticky-motion-large-page-guard-batch")
    if getattr(args, "sticky_motion_sampled_page_guard_budget", False) and not getattr(args, "sticky_motion_wide_pages", False):
        raise ValueError("--sticky-motion-sampled-page-guard-budget requires --sticky-motion-wide-pages")
    if getattr(args, "sticky_motion_roster_stamp", False) and not getattr(args, "sticky_motion_wide_pages", False):
        raise ValueError("--sticky-motion-roster-stamp requires --sticky-motion-wide-pages")
    if (getattr(args, "sticky_motion_guarded_stop_batch", False) or
            getattr(args, "sticky_motion_guarded_velocity_precheck", False)) and not getattr(
                args, "sticky_motion_large_page_guard_batch", False):
        raise ValueError("guarded stops and velocity precheck require --sticky-motion-large-page-guard-batch")
    if getattr(args, "sticky_motion_roster_watch_floor", False) and not (
            getattr(args, "sticky_motion_roster_stamp", False) and getattr(args, "sticky_motion_marker_watch", False)):
        raise ValueError("--sticky-motion-roster-watch-floor requires roster stamps and marker watch")
    if getattr(args, "sticky_motion_ack_roster_stamp", False) and not getattr(args, "sticky_motion_roster_stamp", False):
        raise ValueError("--sticky-motion-ack-roster-stamp requires --sticky-motion-roster-stamp")
    if getattr(args, "sticky_motion_sharded_cold_roster", False) and not getattr(args, "sticky_motion_roster_stamp", False):
        raise ValueError("--sticky-motion-sharded-cold-roster requires --sticky-motion-roster-stamp")
    guard_reuse = getattr(args, "sticky_motion_guard_reuse", False)
    if getattr(args, "sticky_motion_scalar_cold_inventory", False) and not (
            getattr(args, "sticky_motion_page_wire_v2", False) and guard_reuse):
        raise ValueError("--sticky-motion-scalar-cold-inventory requires guarded V2 reuse")
    if guard_reuse and not (
            page_guards and getattr(args, "sticky_motion_base_hints", False)):
        raise ValueError("--sticky-motion-guard-reuse requires --sticky-motion-page-guards and --sticky-motion-base-hints")
    tick_velocity = getattr(args, "sticky_motion_tick_velocity", False)
    velocity_limit = getattr(args, "sticky_motion_tick_velocity_limit", 0)
    if velocity_limit and (velocity_limit not in (24, 28) or not tick_velocity
                           or not getattr(args, "sticky_motion_wide_pages", False)):
        raise ValueError("--sticky-motion-tick-velocity-limit 24 or 28 requires wide guarded V2 and --sticky-motion-tick-velocity")
    if getattr(args, "sticky_motion_guarded_velocity_precheck", False) and not tick_velocity:
        raise ValueError("--sticky-motion-guarded-velocity-precheck requires --sticky-motion-tick-velocity")
    if getattr(args, "sticky_motion_compact_velocity_receipts", False) and not (
            tick_velocity and getattr(args, "sticky_motion_roster_stamp", False)):
        raise ValueError("--sticky-motion-compact-velocity-receipts requires roster stamps and Tick velocity")
    if getattr(args, "sticky_motion_lossless_pages", False) and not getattr(
            args, "sticky_motion_compact_velocity_receipts", False):
        raise ValueError("--sticky-motion-lossless-pages requires --sticky-motion-compact-velocity-receipts")
    if getattr(args, "sticky_motion_guarded_velocity_plan_reuse", False) and not getattr(
            args, "sticky_motion_guarded_velocity_precheck", False):
        raise ValueError("--sticky-motion-guarded-velocity-plan-reuse requires --sticky-motion-guarded-velocity-precheck")
    if getattr(args, "sticky_motion_cold_velocity_batch", False) and not (
            tick_velocity and getattr(args, "sticky_motion_page_wire_v2", False)):
        raise ValueError("--sticky-motion-cold-velocity-batch requires guarded V2 and --sticky-motion-tick-velocity")
    if getattr(args, "sticky_motion_cold_guard_rebase", False) and not (
            getattr(args, "sticky_motion_cold_velocity_batch", False)
            and getattr(args, "sticky_motion_guard_reuse_rebase", False)
            and getattr(args, "sticky_motion_ack_roster_stamp", False)):
        raise ValueError("--sticky-motion-cold-guard-rebase requires --sticky-motion-cold-velocity-batch, "
                         "--sticky-motion-guard-reuse-rebase and --sticky-motion-ack-roster-stamp")
    if getattr(args, "sticky_motion_cold_stop_proof", False) and not (
            getattr(args, "sticky_motion_cold_guard_rebase", False)
            and getattr(args, "sticky_motion_guarded_stop_batch", False)):
        raise ValueError("--sticky-motion-cold-stop-proof requires --sticky-motion-cold-guard-rebase "
                         "and --sticky-motion-guarded-stop-batch")
    if getattr(args, "sticky_motion_guard_reuse_rebase", False) and not (guard_reuse and tick_velocity):
        raise ValueError("--sticky-motion-guard-reuse-rebase requires "
                         "--sticky-motion-guard-reuse and --sticky-motion-tick-velocity")
    tick_velocity_max_wait_ns(tick_velocity, getattr(args, "sticky_motion_tick_velocity_max_wait_ms", 0))
    if getattr(args, "sticky_motion_guarded_route_hint", False) and not page_guards:
        raise ValueError("--sticky-motion-guarded-route-hint requires --sticky-motion-page-guards")
    if tick_velocity and not page_guards:
        raise ValueError("--sticky-motion-tick-velocity requires --sticky-motion-page-guards")
    if page_guards:
        if not (args.sticky_motion_pages and args.sticky_motion_marker_delta):
            raise ValueError("--sticky-motion-page-guards requires --sticky-motion-pages and --sticky-motion-marker-delta")
        if getattr(args, "sticky_motion_compact_read_fusion", False) or getattr(args, "sticky_motion_prelock_read", False):
            raise ValueError("--sticky-motion-page-guards is incompatible with "
                             "--sticky-motion-compact-read-fusion or --sticky-motion-prelock-read")
    if args.sticky_motion_pages and not args.compare_motion_pages:
        raise ValueError("--sticky-motion-pages requires --compare-motion-pages")
    if not args.compare_motion_pages:
        return
    if (args.scenarios != ["mmo"] or args.etcd_members != 3 or not args.durable_sticky_ownership or
            not (args.scoped_work_index or args.revisioned_work_index)):
        raise ValueError("--compare-motion-pages requires MMO, three etcd voters, "
                         "--durable-sticky-ownership and scoped work indexing")
    if args.sticky_motion_marker_delta and not args.sticky_motion_pages:
        raise ValueError("--compare-motion-pages is incompatible with --sticky-motion-marker-delta outside the compact arm")
    if args.durable_motion_ack_velocity and not args.sticky_motion_pages:
        raise ValueError("--compare-motion-pages is incompatible with --durable-motion-ack-velocity outside the compact arm")
    for option in ("sticky_motion_marker_prefetch",
                   "fused_work_tick_read", "revision_hinted_work_tick_read", "durable_handoff_batch", "durable_target_commit"):
        if getattr(args, option):
            raise ValueError("--compare-motion-pages is incompatible with --" + option.replace("_", "-"))


def motion_page_report(args, settings):
    if not getattr(args, "compare_motion_pages", False):
        return {}
    report = {"compare_motion_pages": True, "sticky_motion_pages": settings.get("sticky_motion_pages", False)}
    for policy in ("sticky_motion_base_hints", "sticky_motion_compact_read_fusion", "sticky_motion_prelock_read",
                   "sticky_motion_page_guards", "sticky_motion_page_wire_v2", "sticky_motion_guard_reuse",
                   "sticky_motion_guard_reuse_rebase", "sticky_motion_tick_velocity", "sticky_motion_guarded_route_hint",
                   "sticky_motion_large_page_guard_batch", "sticky_motion_wide_pages", "sticky_motion_sampled_page_guard_budget",
                   "sticky_motion_scalar_cold_inventory", "sticky_motion_roster_stamp", "sticky_motion_cold_velocity_batch",
                   "sticky_motion_compact_velocity_receipts", "sticky_motion_lossless_pages",
                   "sticky_motion_guarded_stop_batch", "sticky_motion_guarded_overlay_prune", "sticky_motion_guarded_velocity_precheck",
                   "sticky_motion_guarded_velocity_plan_reuse",
                   "sticky_motion_roster_watch_floor", "sticky_motion_ack_roster_stamp", "sticky_motion_cold_guard_rebase",
                   "sticky_motion_sharded_cold_roster", "sticky_motion_cold_stop_proof"):
        if settings.get(policy):
            report[policy] = True
    if TICK_VELOCITY_WAIT_FIELD in settings:
        report[TICK_VELOCITY_WAIT_FIELD] = settings[TICK_VELOCITY_WAIT_FIELD]
    if settings.get("sticky_motion_tick_velocity_limit"):
        report["sticky_motion_tick_velocity_limit"] = settings["sticky_motion_tick_velocity_limit"]
    return report


def mesh_config(count, scenario, args):
    def point(x, y):
        return {"X": x, "Y": y}

    def bounds(left, bottom, right, top):
        return {"Min": point(left, bottom), "Max": point(right, top)}

    rectangles = T_EDGE_BOUNDS if getattr(args, "mmo_t_edge_layout", False) else (
        (args.world_size * i / count, 0, args.world_size * (i + 1) / count, args.world_size)
        for i in range(count)
    )
    assignments = [
        {"node": f"node-{i}", "cell": f"cell-{i}", "bounds": bounds(*rectangle)}
        for i, rectangle in enumerate(rectangles)
    ]
    config = {
        "world": "capacity", "space": "overworld", "bounds": bounds(0, 0, args.world_size, args.world_size),
        "assignments": assignments, "chunk_size": args.chunk_size, "index_size": args.chunk_size,
        "tick_interval": round(1_000_000_000 / args.tick_hz), "event_limit": 256,
        "history_limit": 256, "cache_limit": 512, "cache_max_age": 150_000_000,
        "simulation_mode": "event" if scenario == "slg" else "hybrid",
        "secret": secrets.token_urlsafe(32), "client_token": secrets.token_urlsafe(32),
    }
    if getattr(args, "durable_sticky_ownership", False):
        config["durable_sticky_ownership"] = True
    if getattr(args, "durable_sparse_projection", False):
        config["durable_sparse_projection"] = True
    if scenario == "mmo":
        if getattr(args, "worker_tick_catchup", False):
            config["worker_tick_catchup"] = True
        if getattr(args, "etcd_native_kv", False):
            config["etcd_native_kv"] = True
        if getattr(args, "sticky_motion_pages", False):
            config["sticky_motion_pages"] = True
        for policy in ("sticky_motion_base_hints", "sticky_motion_compact_read_fusion", "sticky_motion_prelock_read",
                       "sticky_motion_page_guards", "sticky_motion_page_wire_v2", "sticky_motion_guard_reuse",
                       "sticky_motion_guard_reuse_rebase", "sticky_motion_tick_velocity", "sticky_motion_guarded_route_hint",
                       "sticky_motion_large_page_guard_batch", "sticky_motion_wide_pages", "sticky_motion_sampled_page_guard_budget",
                       "sticky_motion_scalar_cold_inventory", "sticky_motion_roster_stamp", "sticky_motion_cold_velocity_batch",
                       "sticky_motion_compact_velocity_receipts", "sticky_motion_lossless_pages",
                       "sticky_motion_guarded_stop_batch", "sticky_motion_guarded_overlay_prune", "sticky_motion_guarded_velocity_precheck",
                       "sticky_motion_guarded_velocity_plan_reuse",
                       "sticky_motion_roster_watch_floor", "sticky_motion_ack_roster_stamp", "sticky_motion_cold_guard_rebase",
                       "sticky_motion_sharded_cold_roster", "sticky_motion_cold_stop_proof"):
            if getattr(args, policy, False):
                config[policy] = True
        wait_ns = tick_velocity_max_wait_ns(getattr(args, "sticky_motion_tick_velocity", False),
                                            getattr(args, "sticky_motion_tick_velocity_max_wait_ms", 0))
        if wait_ns:
            config[TICK_VELOCITY_WAIT_FIELD] = wait_ns
        if getattr(args, "sticky_motion_tick_velocity_limit", 0):
            config["sticky_motion_tick_velocity_limit"] = args.sticky_motion_tick_velocity_limit
        if getattr(args, "sticky_motion_marker_delta", False):
            config["sticky_motion_marker_delta"] = True
        if getattr(args, "sticky_motion_marker_watch", False):
            config["sticky_motion_marker_watch"] = True
        if getattr(args, "sticky_motion_marker_prefetch", False):
            config["sticky_motion_marker_prefetch"] = True
        if getattr(args, "etcd_leader_read_preference", False):
            config["etcd_leader_read_preference"] = True
        if getattr(args, "etcd_leader_write_preference", False):
            config["etcd_leader_write_preference"] = True
        if getattr(args, "durable_motion_ack_velocity", False):
            config["durable_motion_ack_velocity"] = True
        interval = hybrid_event_interval_ns(getattr(args, "hybrid_event_ms", None))
        if interval is not None:
            config["hybrid_event_interval"] = interval
            if getattr(args, "hybrid_coalesce_due", False):
                config["hybrid_coalesce_due"] = True
    cache_rows = getattr(args, "work_cache_rows", 0)
    if cache_rows:
        config["work_cache_rows"] = cache_rows
    if scenario == "slg" and getattr(args, "event_work_marker_delta", False):
        config["event_work_marker_delta"] = True
        if getattr(args, "event_work_marker_departures", False):
            config["event_work_marker_departures"] = True
        if getattr(args, "event_timer_work_cache", False):
            config["event_timer_work_cache"] = True
            if getattr(args, "event_settled_work_cache", False):
                config["event_settled_work_cache"] = True
                if getattr(args, "event_deadline_work_index", False):
                    config["event_deadline_work_index"] = True
                    if getattr(args, "worker_tick_catchup", False):
                        config["worker_tick_catchup"] = True
                    if getattr(args, "event_deadline_paged_projection", False):
                        config["event_deadline_paged_projection"] = True
        if getattr(args, "event_work_marker_watch", False):
            config["event_work_marker_watch"] = True
    if scenario == "slg" and getattr(args, "durable_event_timer_transfer", False):
        config["durable_event_timer_transfer"] = True
        if getattr(args, "durable_event_timer_activation", False):
            config["durable_event_timer_activation"] = True
        if getattr(args, "durable_event_timer_target_finalize", False):
            config["durable_event_timer_target_finalize"] = True
    if scenario == "slg" and getattr(args, "event_anchored_plans", False):
        config["event_anchored_plans"] = True
    return config


def sample_metrics(dest, node_addresses, label):
    for i, address in enumerate(node_addresses):
        with urlopen("http://" + address + "/metrics", timeout=4) as response:
            (dest / f"worker-{i}-{label}.prom").write_bytes(response.read(2 << 20))


def fetch_worker_metrics(address, *, sampler=None):
    if sampler is not None:
        return sampler.read("http://" + address, METRICS_RESPONSE_LIMIT, response_label="Worker diagnostics",
                            size_error="Worker diagnostics exceeded the response limit")
    with urlopen("http://" + address + "/metrics", timeout=1) as response:
        raw = response.read(METRICS_RESPONSE_LIMIT + 1)
    if len(raw) > METRICS_RESPONSE_LIMIT:
        raise ValueError("Worker diagnostics exceeded the response limit")
    return raw


def worker_command(worldd, config, index, address, ops, store_urls):
    return [worldd, "-mesh", str(config), "-node", f"node-{index}", "-listen", address,
            "-advertise", "http://" + address, "-store", store_urls, "-ops-listen", ops]


def start_etcd(services, binary, data_dir, dest, clients, peers, *, retention_seconds=None, gomaxprocs=None,
               targets=None, wal_dir=None, quota_backend_bytes=None, compaction_batch_limit=None, compaction_sleep_ms=None):
    compaction = etcd_compaction.tuning(compaction_batch_limit, compaction_sleep_ms)
    endpoints = ["http://" + client for client in clients]
    peer_endpoints = ["http://" + peer for peer in peers]
    names = ["capacity"] if len(endpoints) == 1 else [f"capacity-{i}" for i in range(len(endpoints))]
    initial_cluster = ",".join(f"{name}={peer}" for name, peer in zip(names, peer_endpoints, strict=True))
    checks = []
    storage = []
    if retention_seconds is not None:
        storage.extend(("--auto-compaction-mode", "periodic", "--auto-compaction-retention", f"{retention_seconds}s"))
    if quota_backend_bytes is not None:
        storage.extend(("--quota-backend-bytes", str(quota_backend_bytes)))
    storage.extend(etcd_compaction.native_args(compaction))
    for name, endpoint, peer in zip(names, endpoints, peer_endpoints, strict=True):
        log_name = "etcd.log" if len(names) == 1 else f"etcd-{name}.log"
        wal = ["--wal-dir", str(wal_dir / name)] if wal_dir is not None else []
        store = services.enter_context(process([
            binary, "--name", name, "--data-dir", str(data_dir / name),
            "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint,
            "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
            "--initial-cluster", initial_cluster, "--initial-cluster-token", data_dir.name,
            *storage, *wal, "--enable-grpc-gateway=true",
        ], dest / log_name, **role_env_options(gomaxprocs)))
        if targets is not None:
            targets.append(ResourceTarget(name, "etcd", store, endpoint))
        checks.append((store, endpoint + "/readyz"))
    wait_ready(checks)
    layout = {
        "configured_members": [{"name": name, "client": client, "peer": peer}
                               for name, client, peer in zip(names, endpoints, peer_endpoints, strict=True)],
    }
    if retention_seconds is not None:
        layout["auto_compaction"] = {"mode": "periodic", "retention_seconds": retention_seconds}
    if quota_backend_bytes is not None:
        layout["quota_backend_bytes"] = quota_backend_bytes
    if compaction:
        layout["compaction_tuning"] = compaction
    if wal_dir is not None:
        layout["wal_root"] = str(wal_dir.parent)
        for member in layout["configured_members"]:
            member["wal_dir"] = str(wal_dir / member["name"])
    (dest / "etcd-layout.json").write_text(json.dumps(layout, indent=2) + "\n")
    return endpoints


def run_case(args, scenario, workers, binaries, *, on_etcd_ready=None, etcd_backend_root=None, worker_group=None):
    name = f"{scenario}-{workers}"
    dest = args.output / name
    dest.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="dwe-capacity-") as data_dir, ExitStack() as services:
        wal_dir = None
        if args.etcd_wal_root is not None:
            wal_dir = Path(services.enter_context(tempfile.TemporaryDirectory(
                prefix="dwe-capacity-wal-", dir=args.etcd_wal_root)))
        ports = (addresses(2 * (args.etcd_members + workers)) if worker_group is None else
                 worker_group.addresses(args.etcd_members, workers))
        store_clients = ports[:args.etcd_members]
        store_peers = ports[args.etcd_members:2 * args.etcd_members]
        worker_ports = ports[2 * args.etcd_members:]
        clients, diagnostics = worker_ports[:workers], worker_ports[workers:]
        data = Path(data_dir)
        backend = data
        if etcd_backend_root is not None:
            backend = Path(services.enter_context(tempfile.TemporaryDirectory(
                prefix="dwe-capacity-", dir=etcd_backend_root)))
        linux_io_ms = getattr(args, "linux_io_sample_ms", 0)
        targets = [] if args.etcd_sample_ms or args.process_sample_ms or linux_io_ms else None
        endpoints = start_etcd(services, binaries["etcd"], backend, dest, store_clients, store_peers,
                               retention_seconds=args.etcd_retention_seconds, gomaxprocs=args.etcd_gomaxprocs,
                               targets=targets, wal_dir=wal_dir,
                               quota_backend_bytes=getattr(args, "etcd_quota_backend_bytes", None),
                               compaction_batch_limit=getattr(args, "etcd_compaction_batch_limit", None),
                               compaction_sleep_ms=getattr(args, "etcd_compaction_sleep_ms", None))
        if on_etcd_ready is not None:
            observe_before_cleanup = on_etcd_ready(backend, wal_dir, dest)
            if observe_before_cleanup is not None:
                services.callback(observe_before_cleanup)
        if any(getattr(args, f"{role}_gomaxprocs") is not None for role in ("etcd", "worker", "bot")):
            (dest / "process-limits.json").write_text(json.dumps({"profile": scenario, "roles": role_limits(args)}, indent=2) + "\n")
        store_urls = ",".join(endpoints)
        config = data / "mesh.json"
        settings = mesh_config(workers, scenario, args)
        settings["store_endpoints"] = endpoints
        if args.scoped_work_index or args.revisioned_work_index:
            settings["scoped_work_index"] = True
        if args.revisioned_work_index:
            settings["revisioned_work_index"] = True
        if args.fused_work_tick_read:
            settings["fused_work_tick_read"] = True
        if args.revision_hinted_work_tick_read:
            settings["revision_hinted_work_tick_read"] = True
        if args.durable_tick_parallelism is not None:
            settings["durable_tick_parallelism"] = args.durable_tick_parallelism
        if args.durable_motion_batch_size is not None:
            settings["durable_motion_batch_size"] = args.durable_motion_batch_size
        if args.durable_handoff_batch:
            settings["durable_handoff_batch"] = True
        if args.durable_target_commit:
            settings["durable_target_commit"] = True
        config.write_text(json.dumps(settings))
        config.chmod(0o600)
        checks = []
        for i, (address, ops) in enumerate(zip(clients, diagnostics)):
            command = worker_command(binaries["worldd"], config, i, address, ops, store_urls)
            if i == args.profile_worker:
                command.append("-pprof")
            log = dest / f"worker-{i}.log"
            environment = role_env_options(args.worker_gomaxprocs)
            if worker_group is None:
                service, local = services.enter_context(process(command, log, **environment)), True
            else:
                service, local = worker_group.start(services, i, command, log, environment)
            if targets is not None and local:
                targets.append(ResourceTarget(f"node-{i}", "worker", service))
            checks.append((service, "http://" + address + "/readyz"))
        if worker_group is not None:
            worker_group.launch_external(config, args.worker_gomaxprocs)
        wait_ready(checks)
        sample_metrics(dest, diagnostics, "before")
        if worker_group is not None:
            worker_group.capture(dest, "before")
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
        if args.round_interval is not None:
            bot.extend(("-round-interval", args.round_interval))
        if args.batch_aoi:
            bot.append("-batch-aoi")
        if scenario == "mmo":
            bot.extend(("-parallelism", str(args.parallelism)))
            if args.aoi_limit > 0:
                bot.extend(("-aoi-limit", str(args.aoi_limit)))
            if args.npc_patrol:
                bot.append("-npc-patrol")
        else:
            if args.slg_chunk_coverage:
                bot.append("-slg-chunk-coverage")
            if args.slg_retained_observation:
                bot.append("-slg-retained-observation")
            if troop_parallelism := getattr(args, "slg_troop_parallelism", 0):
                bot.extend(("-slg-troop-parallelism", str(troop_parallelism)))
        worker_diagnostics = {f"node-{i}": address for i, address in enumerate(diagnostics)}
        windows_hints16k_bot = worker_group is not None and getattr(worker_group, "runs_windows_hints16k_bot", False)
        persistent_samplers = getattr(args, "persistent_samplers", False)
        profile = None
        resource_capture = None
        timed_out = False
        report = {}
        try:
            with ExitStack() as capture:
                if args.tick_sample_ms:
                    sampler = capture.enter_context(LoopbackMetrics(1)) if persistent_samplers else None
                    options_for_worker = {} if sampler is None else {"sampler": sampler}
                    capture.enter_context(collect_worker_ticks(
                        dest / "worker-ticks.jsonl", worker_diagnostics, args.tick_sample_ms,
                        lambda name: fetch_worker_metrics(worker_diagnostics[name], **options_for_worker),
                        **options_for_worker,
                    ))
                if args.profile_worker is not None or targets is not None:
                    marker = Path(data_dir) / "workload-start"
                    bot.extend(("-workload-start-file", str(marker)))
                if args.profile_worker is not None:
                    profile = capture.enter_context(capture_worker_cpu(
                        args.profile_worker, diagnostics[args.profile_worker], args.profile_seconds, marker,
                    ))
                if windows_hints16k_bot:
                    if targets is None:
                        raise ValueError("Windows 16K Bot requires local resource sampling")
                    bot = worker_group.prepare_windows_hints16k_bot(bot, marker)
                    raw_report, raw_log = dest / "bot-report.raw.json", dest / "bot-stderr.raw.txt"
                    result = capture.enter_context(raw_report.open("xb"))
                    log = capture.enter_context(raw_log.open("xb"))
                else:
                    result = capture.enter_context((dest / "report.json").open("w"))
                    log = capture.enter_context((dest / "bot.log").open("w"))
                bot_environment = role_env_options(args.bot_gomaxprocs)
                sample_options = {"linux_io_ms": linux_io_ms} if linux_io_ms else {}
                if persistent_samplers:
                    sample_options["persistent_sampler"] = True
                if worker_group is not None and getattr(worker_group, "runs_mac_bot", False):
                    if targets is None:
                        raise ValueError("Mac Bot requires Windows resource sampling")
                    with collect_resources(
                            marker, targets, args.etcd_sample_ms, args.process_sample_ms, **sample_options,
                    ) as resource_capture:
                        status, timed_out = worker_group.run_mac_bot(
                            bot, marker, args.timeout, args.process_sample_ms, dest, result, log)
                        completed = subprocess.CompletedProcess(bot, status)
                elif targets is None and worker_group is None:
                    completed = subprocess.run(bot, cwd=ROOT, stdout=result, stderr=log, timeout=args.timeout,
                                               **bot_environment)
                else:
                    with subprocess.Popen(bot, cwd=ROOT, stdout=result, stderr=log, **bot_environment) as child:
                        try:
                            with ExitStack() as samples:
                                if targets is not None:
                                    targets.append(ResourceTarget("bot", "bot", child))
                                    resource_capture = samples.enter_context(collect_resources(
                                        marker, targets, args.etcd_sample_ms, args.process_sample_ms, **sample_options))
                                options = {} if worker_group is None else {"check": worker_group.check}
                                status, timed_out = wait_sampled_bot(child, args.timeout, **options)
                                completed = subprocess.CompletedProcess(bot, status)
                        except BaseException:
                            child.kill()
                            child.wait()
                            raise
            if windows_hints16k_bot:
                worker_group.record_windows_hints16k_bot(child, bot, marker, dest, completed.returncode, timed_out)
                shutil.copyfile(raw_report, dest / "report.json")
                shutil.copyfile(raw_log, dest / "bot.log")
            sample_metrics(dest, diagnostics, "after")
            if worker_group is not None:
                worker_group.capture(dest, "after")
            try:
                decoded = json.loads((dest / "report.json").read_text())
                if not isinstance(decoded, dict):
                    raise ValueError("expected a bot JSON report object")
                report = decoded
                if timed_out:
                    report["bot_process_timed_out"] = True
                if settings.get("worker_tick_catchup"):
                    report["worker_tick_catchup"] = True
                if "hybrid_event_interval" in settings:
                    report["hybrid_event_interval_ns"] = settings["hybrid_event_interval"]
                    if settings.get("hybrid_coalesce_due"):
                        report["hybrid_coalesce_due"] = True
                if "work_cache_rows" in settings:
                    report["work_cache_rows"] = settings["work_cache_rows"]
                if settings.get("event_work_marker_delta"):
                    report["event_work_marker_delta"] = True
                if settings.get("event_work_marker_departures"):
                    report["event_work_marker_departures"] = True
                if settings.get("event_timer_work_cache"):
                    report["event_timer_work_cache"] = True
                if settings.get("event_settled_work_cache"):
                    report["event_settled_work_cache"] = True
                if settings.get("event_work_marker_watch"):
                    report["event_work_marker_watch"] = True
                if settings.get("event_deadline_work_index"):
                    report["event_deadline_work_index"] = True
                if settings.get("worker_tick_catchup"):
                    report["worker_tick_catchup"] = True
                if settings.get("event_deadline_paged_projection"):
                    report["event_deadline_paged_projection"] = True
                if settings.get("durable_event_timer_transfer"):
                    report["durable_event_timer_transfer"] = True
                    if settings.get("durable_event_timer_activation"):
                        report["durable_event_timer_activation"] = True
                    if settings.get("durable_event_timer_target_finalize"):
                        report["durable_event_timer_target_finalize"] = True
                if settings.get("etcd_leader_read_preference"):
                    report["etcd_leader_read_preference"] = True
                if settings.get("etcd_leader_write_preference"):
                    report["etcd_leader_write_preference"] = True
                if settings.get("etcd_native_kv"):
                    report["etcd_native_kv"] = True
                if settings.get("event_anchored_plans"):
                    report["event_anchored_plans"] = True
                if settings.get("durable_motion_ack_velocity"):
                    report["durable_motion_ack_velocity"] = True
                if settings.get("durable_sticky_ownership"):
                    report["durable_sticky_ownership"] = True
                if settings.get("durable_sparse_projection"):
                    report["durable_sparse_projection"] = True
                if settings.get("sticky_motion_marker_delta"):
                    report["sticky_motion_marker_delta"] = True
                if settings.get("sticky_motion_marker_watch"):
                    report["sticky_motion_marker_watch"] = True
                if settings.get("sticky_motion_marker_prefetch"):
                    report["sticky_motion_marker_prefetch"] = True
                motion_settings = motion_page_report(args, settings)
                report.update(motion_settings)
                if timed_out or motion_settings or any(key in settings for key in (
                        "hybrid_event_interval", "worker_tick_catchup", "work_cache_rows", "event_work_marker_delta",
                        "etcd_native_kv",
                        "durable_event_timer_transfer", "event_anchored_plans", "etcd_leader_read_preference", "etcd_leader_write_preference",
                        "durable_sticky_ownership", "durable_motion_ack_velocity", "durable_sparse_projection",
                        "sticky_motion_marker_delta",
                        "sticky_motion_marker_prefetch", "sticky_motion_marker_watch")):
                    (dest / "report.json").write_text(json.dumps(report, indent=2) + "\n")
            except ValueError:
                if timed_out:
                    raise RuntimeError(f"bot exceeded its {args.timeout}s process budget without a report") from None
                if completed.returncode != 0:
                    raise RuntimeError(f"bot exited with status {completed.returncode}, see {dest / 'bot.log'}") from None
                raise
        finally:
            profile_issue = write_worker_profile(dest, profile, report) if profile is not None else None
            if resource_capture is not None:
                write_resource_observation(dest, resource_capture, report, scenario, args)
        bot_failures = []
        if args.round_interval is not None:
            bot_summary = summarize_bot_schedule(report, args.samples, args.max_bot_start_lag_ms)
            (dest / "bot-schedule.json").write_text(json.dumps(bot_summary, indent=2) + "\n")
            bot_failures = bot_summary["failures"]
        gate_failures = []
        if args.tick_sample_ms:
            options = {"persistent_sampler": True} if persistent_samplers else {}
            summary = write_worker_cadence(dest, report, worker_diagnostics, args.tick_sample_ms, args.min_worker_tick_hz,
                                           **options)
            gate_failures = summary.get("gate", {}).get("failures", [])
        if timed_out:
            raise RuntimeError(f"bot exceeded its {args.timeout}s process budget, see {dest / 'report.json'}")
        if completed.returncode != 0:
            raise RuntimeError(f"bot exited with status {completed.returncode}, see {dest / 'bot.log'}")
        if bot_failures:
            raise RuntimeError(f"Bot schedule gate failed ({', '.join(bot_failures)}), see {dest / 'bot-schedule.json'}")
        if gate_failures:
            raise RuntimeError(f"Worker Tick gate failed ({', '.join(gate_failures)}), see {dest / 'worker-cadence.json'}")
        if profile_issue:
            profile_path = dest / f"worker-{args.profile_worker}-cpu-profile.json"
            raise RuntimeError(f"Worker CPU profile unavailable ({profile_issue}), see {profile_path}")
        if worker_group is not None and getattr(worker_group, "runs_mac_bot", False):
            worker_group.validate_bot_clock()
        print(f"{name}: {dest / 'report.json'}", flush=True)


def main(argv=None, *, prebuilt_binaries=None, on_etcd_ready=None, etcd_backend_root=None, worker_group=None,
         compaction_sleep_5ms=False):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for reports and logs")
    parser.add_argument("--workers", type=int, choices=(1, 2, 4, 8), nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--etcd-members", type=int, choices=(1, 3), default=1,
                        help="number of local etcd voting members")
    parser.add_argument("--etcd-retention-seconds", type=int,
                        help="enable periodic etcd compaction in the temporary cluster with this history window")
    parser.add_argument("--etcd-quota-backend-bytes", type=int,
                        help="override the backend quota in bytes for each disposable etcd process")
    etcd_compaction.add_arguments(parser)
    parser.add_argument("--etcd-wal-root", type=Path,
                        help="existing directory for disposable per-member etcd WALs; backend data stays in its usual directory")
    add_resource_arguments(parser)
    parser.add_argument("--persistent-samplers", action="store_true",
                        help="reuse private loopback HTTP connections for periodic Worker and etcd metrics")
    parser.add_argument("--scenarios", choices=("mmo", "slg"), nargs="+", default=["mmo", "slg"])
    parser.add_argument("--entities", type=int, default=64)
    parser.add_argument("--observers", type=int, default=8)
    parser.add_argument("--movers", type=int, default=8)
    schedule = parser.add_mutually_exclusive_group()
    schedule.add_argument("--duration", help="paced workload duration (default 3s)")
    schedule.add_argument("--samples", type=int, help="number of paced mesh rounds")
    parser.add_argument("--round-interval", help="positive Go duration between Bot rounds, independent of the Worker Tick")
    parser.add_argument("--max-bot-start-lag-ms", type=int, help="maximum allowed start lag with --round-interval")
    parser.add_argument("--batch-aoi", action="store_true", help="share one AOI snapshot per round")
    parser.add_argument("--slg-chunk-coverage", action="store_true",
                        help="enable Chunk coverage for large SLG camera selections")
    parser.add_argument("--slg-retained-observation", action="store_true",
                        help="retain remote candidates across batched SLG camera queries")
    parser.add_argument("--aoi-limit", type=int, default=0, help="maximum authorized entities per MMO observer")
    parser.add_argument("--parallelism", type=int, default=1, help="maximum concurrent MMO inputs or observations per phase (1–256)")
    parser.add_argument("--npc-patrol", action="store_true", help="enable patrol for background MMO NPCs")
    parser.add_argument("--scoped-work-index", action="store_true", help="read durable tick records by Worker ownership")
    parser.add_argument("--revisioned-work-index", action="store_true", help="enable revisioned cold record reuse in the temporary store")
    parser.add_argument("--work-cache-rows", type=int, default=0,
                        help="override the revisioned Worker cold cache row limit (1–16384, 0 uses the default)")
    parser.add_argument("--event-work-marker-delta", action="store_true",
                        help="prove complete SLG work markers using bounded deltas (requires --revisioned-work-index)")
    parser.add_argument("--event-work-marker-departures", action="store_true",
                        help="prove absent SLG departure markers (requires --event-work-marker-delta)")
    parser.add_argument("--event-timer-work-cache", action="store_true",
                        help="reuse verified SLG timer rows (requires --event-work-marker-delta)")
    parser.add_argument("--event-settled-work-cache", action="store_true",
                        help="reuse verified settled SLG rows (requires --event-timer-work-cache)")
    parser.add_argument("--event-deadline-work-index", action="store_true",
                        help="read due SLG work from its persistent index (requires --event-settled-work-cache)")
    parser.add_argument("--worker-tick-catchup", action="store_true",
                        help="retain up to two older deadlines on a single durable MMO or V5 SLG Tick cadence")
    parser.add_argument("--event-deadline-paged-projection", action="store_true",
                        help="use immutable sparse projection pages with --event-deadline-work-index")
    parser.add_argument("--fused-work-tick-read", action="store_true",
                        help="combine bounded work-index and authority reads (requires --revisioned-work-index)")
    parser.add_argument("--revision-hinted-work-tick-read", action="store_true",
                        help="reuse acknowledged motion rows under a current revision proof (requires --fused-work-tick-read)")
    parser.add_argument("--etcd-leader-write-preference", action="store_true",
                        help="prefer the observed etcd voting leader for the first write attempt")
    parser.add_argument("--etcd-leader-read-preference", action="store_true",
                        help="prefer the observed etcd leader for linearizable MMO reads with exactly three voters")
    parser.add_argument("--durable-motion-ack-velocity", action="store_true",
                        help="use acknowledged canonical motion proofs for durable MMO guarded input")
    parser.add_argument("--durable-sticky-ownership", action="store_true",
                        help="keep authority assigned to the initial Worker during movement")
    parser.add_argument("--sticky-motion-marker-delta", action="store_true",
                        help="prove fixed-ownership MMO motion markers from a bounded delta")
    parser.add_argument("--sticky-motion-marker-watch", action="store_true",
                        help="prove fixed-ownership MMO motion markers from an identified watch")
    parser.add_argument("--sticky-motion-compact-read-fusion", action="store_true",
                        help="combine a compact base/page read with the sticky marker proof")
    parser.add_argument("--sticky-motion-prelock-read", action="store_true",
                        help="speculatively read the sticky compact inventory before the motion lock")
    parser.add_argument("--sticky-motion-page-guards", action="store_true",
                        help="compare motion page guards in the compact motion treatment")
    parser.add_argument("--sticky-motion-page-wire-v2", action="store_true",
                        help="encode new guarded motion pages with the compact v2 wire format")
    parser.add_argument("--durable-sparse-projection", action="store_true",
                        help="publish bounded patches of changed durable replicas")
    parser.add_argument("--sticky-motion-scalar-cold-inventory", action="store_true",
                        help="keep proved stationaries scalar inside the guarded V2 Tick")
    parser.add_argument("--sticky-motion-guarded-stop-batch", action="store_true",
                        help="keep fenced automatic stops in the guarded V2 motion transaction")
    parser.add_argument("--sticky-motion-guarded-overlay-prune", action="store_true",
                        help="prune superseded overlays in V2 pages already being rewritten")
    parser.add_argument("--sticky-motion-guarded-velocity-precheck", action="store_true",
                        help="send only eligible guarded velocity inputs with the motion transaction")
    parser.add_argument("--sticky-motion-guarded-velocity-plan-reuse", action="store_true",
                        help="reuse the encoded warm input payload from precheck through one fenced Tick")
    parser.add_argument("--sticky-motion-cold-velocity-batch", action="store_true",
                        help="durably batch guarded velocity changes for stationary entities")
    parser.add_argument("--sticky-motion-cold-guard-rebase", action="store_true",
                        help="retain proved same-page bases after confirmed cold velocity writes")
    parser.add_argument("--sticky-motion-cold-stop-proof", action="store_true",
                        help="use a confirmed Stop sample to fence a separate cold velocity CAS")
    parser.add_argument("--sticky-motion-ack-roster-stamp", action="store_true",
                        help="advance the local roster using confirmed writes with a stamp witness")
    parser.add_argument("--sticky-motion-sharded-cold-roster", action="store_true",
                        help="share unchanged buckets of proved stationary work rows")
    parser.add_argument("--sticky-motion-roster-watch-floor", action="store_true",
                        help="advance a continuous marker watch to a verified roster stamp revision")
    parser.add_argument("--sticky-motion-roster-stamp", action="store_true",
                        help="prove unchanged work membership with the durable roster stamp")
    parser.add_argument("--sticky-motion-compact-velocity-receipts", action="store_true",
                        help="pin compact guarded velocity receipts in a fresh wide roster namespace")
    parser.add_argument("--sticky-motion-lossless-pages", action="store_true",
                        help="pin the research V3 page codec in a fresh compact-receipt namespace")
    parser.add_argument("--sticky-motion-wide-pages", action="store_true",
                        help="provision guarded V2 pages with larger physical cohorts")
    parser.add_argument("--sticky-motion-large-page-guard-batch", action="store_true",
                        help="group guarded V2 motion cohorts within the transaction budget")
    parser.add_argument("--sticky-motion-sampled-page-guard-budget", action="store_true",
                        help="size guarded motion batches from complete wide-page samples")
    parser.add_argument("--sticky-motion-guard-reuse", action="store_true",
                        help="reuse compact bases when the current cohort guard proves them unchanged")
    parser.add_argument("--sticky-motion-guard-reuse-rebase", action="store_true",
                        help="refresh cached compact rows from acknowledged in-Tick velocity writes")
    parser.add_argument("--sticky-motion-tick-velocity", action="store_true",
                        help="commit queued guarded velocity commands with their Tick")
    add_tick_velocity_wait_argument(parser)
    parser.add_argument("--sticky-motion-tick-velocity-limit", type=int, choices=(0, 24, 28), default=0,
                        help="admit 24 or 28 queued inputs per Worker Tick in the wide guarded treatment")
    parser.add_argument("--sticky-motion-guarded-route-hint", action="store_true",
                        help="refresh trusted guarded velocity routes from acknowledged replies")
    parser.add_argument("--sticky-motion-base-hints", action="store_true",
                        help="prove unchanged physical bases when sampling compact motion pages")
    parser.add_argument("--sticky-motion-marker-prefetch", action="store_true",
                        help="read bounded canonical rows in the fixed-ownership marker delta transaction")
    parser.add_argument("--compare-motion-pages", action="store_true",
                        help="record the shared sticky 10k MMO configuration for the motion-page comparison")
    parser.add_argument("--sticky-motion-pages", action="store_true",
                        help="use the durable compact motion-page format for the comparison treatment")
    parser.add_argument("--etcd-native-kv", action="store_true",
                        help="use native etcd KV RPCs for exact reads and writes on tagged MMO Workers")
    parser.add_argument("--durable-tick-parallelism", type=int, choices=range(1, 33), metavar="1–32",
                        help="maximum concurrent slow jobs per durable Worker tick (engine default 4)")
    parser.add_argument("--durable-motion-batch-size", type=int, choices=range(64, 95), metavar="64–94",
                        help="maximum entities per same-cell durable motion batch (default 64)")
    parser.add_argument("--durable-handoff-batch", action="store_true",
                        help="batch pure fixed-tick handoffs in the durable Worker")
    parser.add_argument("--durable-target-commit", action="store_true",
                        help="let the target finalize prepared pure motion batches (requires --durable-handoff-batch)")
    parser.add_argument("--event-work-marker-watch", action="store_true",
                        help="use proved Watch inventory with existing SLG marker fallback")
    parser.add_argument("--durable-event-timer-transfer", action="store_true",
                        help="seal due timer handoffs directly in Transferring for durable SLG Workers")
    parser.add_argument("--durable-event-timer-target-finalize", action="store_true",
                        help="delegate newly prepared V5 due timer transfers to their target Worker")
    parser.add_argument("--durable-event-timer-activation", action="store_true",
                        help="publish due timer handoffs without the forwarding write")
    parser.add_argument("--event-anchored-plans", action="store_true",
                        help="commit anchored plans on the durable SLG ingress without a second authority read")
    parser.add_argument("--world-size", type=int, default=4096)
    parser.add_argument("--mmo-t-edge-layout", action="store_true",
                        help="use the fixed eight-Cell T-edge trial on the 4096/16 MMO map")
    parser.add_argument("--chunk-size", type=int, default=16)
    parser.add_argument("--tick-hz", type=int, default=20)
    parser.add_argument("--hybrid-event-ms", type=int, help="independent Hybrid event poll interval for MMO Workers (milliseconds)")
    parser.add_argument("--hybrid-coalesce-due", action="store_true",
                        help="share the authority sample for already due Hybrid deadlines (requires --hybrid-event-ms)")
    add_tick_arguments(parser)
    parser.add_argument("--profile-worker", type=int, help="zero-based local Worker to profile during the workload")
    parser.add_argument("--profile-seconds", type=int,
                        help=f"duration of the CPU profile in seconds (default {PROFILE_DEFAULT_SECONDS})")
    parser.add_argument("--mmo-distribution", default="walk",
                        help="uniform, walk, cross (one edge), cross-all (shared edges), or hotspot")
    parser.add_argument("--slg-distribution", default="pan")
    parser.add_argument("--slg-troop-parallelism", type=int, choices=range(1, 33), default=0, metavar="1–32",
                        help="opt into phased SLG pan/zoom dispatch at this width")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--timeout", type=int, default=180, help="maximum seconds per bot process")
    args = parser.parse_args(argv)
    try:
        validate_motion_page_arguments(args)
        if args.mmo_t_edge_layout and (args.scenarios != ["mmo"] or args.workers != [len(T_EDGE_BOUNDS)] or
                                       (args.world_size, args.chunk_size) != (4096, 16)):
            raise ValueError("--mmo-t-edge-layout requires the fixed eight-Worker 4096/16 MMO layout")
        compaction = etcd_compaction.tuning(args.etcd_compaction_batch_limit, args.etcd_compaction_sleep_ms)
        fixed_batch_trial = is_fixed_walk_compaction_trial(args, compaction_sleep_5ms=compaction_sleep_5ms)
        if compaction_sleep_5ms and (not fixed_batch_trial or not getattr(worker_group, "runs_mac_bot", False)):
            raise ValueError("5 ms compaction sleep requires the fixed T-edge Mac Bot offer")
        if compaction and not (is_standard_cross_10k(args) or fixed_batch_trial):
            raise ValueError("etcd compaction tuning requires the 10k cross-all MMO or the fixed guarded 100k walk batch trial")
    except ValueError as err:
        parser.error(str(err))
    if args.etcd_retention_seconds is not None and args.etcd_retention_seconds <= 0:
        parser.error("--etcd-retention-seconds must be positive")
    if args.etcd_quota_backend_bytes is not None and args.etcd_quota_backend_bytes <= 0:
        parser.error("--etcd-quota-backend-bytes must be positive")
    if args.etcd_leader_write_preference and not args.etcd_leader_read_preference:
        parser.error("--etcd-leader-write-preference requires --etcd-leader-read-preference")
    if args.etcd_leader_read_preference and (args.etcd_members != 3 or "mmo" not in args.scenarios):
        parser.error("--etcd-leader-read-preference requires MMO and exactly three etcd voters")
    if args.etcd_native_kv and (not args.mmo_t_edge_layout or args.scenarios != ["mmo"] or args.etcd_members != 3):
        parser.error("--etcd-native-kv requires the three-voter T-edge MMO fixture")
    if args.durable_motion_ack_velocity and "mmo" not in args.scenarios:
        parser.error("--durable-motion-ack-velocity requires MMO with a durable authority store")
    if args.sticky_motion_marker_delta:
        if args.sticky_motion_pages and not args.revisioned_work_index:
            parser.error("--sticky-motion-marker-delta with --sticky-motion-pages requires --revisioned-work-index")
        if not args.sticky_motion_pages and ("mmo" not in args.scenarios or not args.durable_sticky_ownership or
                                             not args.revision_hinted_work_tick_read):
            parser.error("--sticky-motion-marker-delta requires MMO, --durable-sticky-ownership and "
                         "--revision-hinted-work-tick-read")
    if args.sticky_motion_marker_prefetch and not args.sticky_motion_marker_delta:
        parser.error("--sticky-motion-marker-prefetch requires --sticky-motion-marker-delta")
    if args.sticky_motion_marker_watch and ("mmo" not in args.scenarios or not args.sticky_motion_marker_delta):
        parser.error("--sticky-motion-marker-watch requires MMO and --sticky-motion-marker-delta")
    if args.durable_sparse_projection and not args.revisioned_work_index:
        parser.error("--durable-sparse-projection requires --revisioned-work-index")
    if not 0 <= args.work_cache_rows <= 16384 or (args.work_cache_rows and not args.revisioned_work_index):
        parser.error("--work-cache-rows must be zero or 1–16384 with --revisioned-work-index")
    if args.event_work_marker_delta and ("slg" not in args.scenarios or not args.revisioned_work_index):
        parser.error("--event-work-marker-delta requires an SLG scenario with --revisioned-work-index")
    if args.event_work_marker_departures and not args.event_work_marker_delta:
        parser.error("--event-work-marker-departures requires --event-work-marker-delta")
    if args.event_work_marker_watch and not args.event_work_marker_delta:
        parser.error("--event-work-marker-watch requires --event-work-marker-delta")
    if args.event_timer_work_cache and (args.scenarios != ["slg"] or not args.event_work_marker_delta):
        parser.error("--event-timer-work-cache requires --scenarios slg and --event-work-marker-delta")
    if args.event_settled_work_cache and (args.scenarios != ["slg"] or not args.event_timer_work_cache):
        parser.error("--event-settled-work-cache requires --scenarios slg and --event-timer-work-cache")
    if args.event_deadline_work_index and (args.scenarios != ["slg"] or
                                            not args.event_settled_work_cache or not args.event_work_marker_delta):
        parser.error("--event-deadline-work-index requires --scenarios slg, --event-settled-work-cache and --event-work-marker-delta")
    if args.event_deadline_paged_projection and not args.event_deadline_work_index:
        parser.error("--event-deadline-paged-projection requires --event-deadline-work-index")
    if args.fused_work_tick_read and not args.revisioned_work_index:
        parser.error("--fused-work-tick-read requires --revisioned-work-index")
    if args.revision_hinted_work_tick_read and not args.fused_work_tick_read:
        parser.error("--revision-hinted-work-tick-read requires --fused-work-tick-read")
    if args.durable_target_commit and not args.durable_handoff_batch:
        parser.error("--durable-target-commit requires --durable-handoff-batch")
    if args.durable_event_timer_transfer and "slg" not in args.scenarios:
        parser.error("--durable-event-timer-transfer requires an SLG scenario")
    if args.durable_event_timer_target_finalize and (not args.durable_event_timer_transfer or
                                               not args.event_deadline_work_index or args.durable_sticky_ownership):
        parser.error("--durable-event-timer-target-finalize requires --durable-event-timer-transfer and --event-deadline-work-index with spatially coupled ownership")
    if args.durable_event_timer_activation and not args.durable_event_timer_transfer:
        parser.error("--durable-event-timer-activation requires --durable-event-timer-transfer")
    if args.event_anchored_plans and "slg" not in args.scenarios:
        parser.error("--event-anchored-plans requires an SLG scenario")
    if args.duration is None:
        args.duration = "3s"
    if args.max_bot_start_lag_ms is not None and (
            args.round_interval is None or not 0 <= args.max_bot_start_lag_ms <= 3_600_000):
        parser.error("--max-bot-start-lag-ms requires --round-interval and must be between 0 and 3600000")
    if args.profile_worker is not None and not 0 <= args.profile_worker < min(args.workers):
        parser.error("profile-worker must identify a Worker in every selected layout")
    if args.profile_seconds is not None and (args.profile_worker is None or not 1 <= args.profile_seconds <= PROFILE_MAX_SECONDS):
        parser.error(f"profile-seconds requires profile-worker and must be between 1 and {PROFILE_MAX_SECONDS}")
    if args.profile_seconds is None:
        args.profile_seconds = PROFILE_DEFAULT_SECONDS
    try:
        validate_tick_arguments(args)
        validate_resource_arguments(args)
        if args.persistent_samplers and not (args.tick_sample_ms or args.etcd_sample_ms):
            raise ValueError("persistent samplers require Worker or etcd sample collection")
        hybrid_event_interval_ns(args.hybrid_event_ms)
    except ValueError as err:
        parser.error(str(err))
    if args.samples is not None and args.samples < 1:
        parser.error("samples must be positive")
    if args.aoi_limit < 0:
        parser.error("aoi-limit must be nonnegative")
    if not 1 <= args.parallelism <= 256:
        parser.error("parallelism must be between 1 and 256")
    if "mmo" not in args.scenarios and (args.aoi_limit > 0 or args.npc_patrol or args.parallelism > 1):
        parser.error("aoi-limit, npc-patrol and parallelism above 1 require an MMO scenario")
    if args.hybrid_coalesce_due and args.hybrid_event_ms is None:
        parser.error("--hybrid-coalesce-due requires --hybrid-event-ms")
    if args.hybrid_event_ms is not None and "mmo" not in args.scenarios:
        parser.error("--hybrid-event-ms requires an MMO scenario")
    if args.worker_tick_catchup:
        if args.event_deadline_work_index:
            if args.scenarios != ["slg"]:
                parser.error("--worker-tick-catchup with --event-deadline-work-index requires --scenarios slg")
        elif "mmo" not in args.scenarios or args.hybrid_event_ms is not None:
            parser.error("--worker-tick-catchup requires --event-deadline-work-index for SLG or a single durable MMO Tick lane")
    if "slg" not in args.scenarios and args.slg_chunk_coverage:
        parser.error("slg-chunk-coverage requires an SLG scenario")
    if args.slg_retained_observation and ("slg" not in args.scenarios or not args.batch_aoi):
        parser.error("--slg-retained-observation requires an SLG scenario and --batch-aoi")
    if args.slg_troop_parallelism and ("slg" not in args.scenarios or args.slg_distribution not in ("pan", "zoom")):
        parser.error("--slg-troop-parallelism requires an SLG pan or zoom scenario")
    if min(args.entities, args.observers, args.world_size, args.chunk_size, args.timeout) < 1 or not 1 <= args.tick_hz <= 1000:
        parser.error("entities, observers, sizes and timeout must be positive and tick-hz must be 1–1000")
    if args.movers < 0 or args.movers > args.entities:
        parser.error("movers must be between zero and entities")
    if args.world_size % (args.chunk_size * max(args.workers)):
        parser.error("worker stripes must contain whole chunks")
    if len(set(args.workers)) != len(args.workers) or len(set(args.scenarios)) != len(args.scenarios):
        parser.error("repeat trials with separate output directories")
    if args.etcd_wal_root is not None:
        try:
            args.etcd_wal_root = args.etcd_wal_root.resolve(strict=True)
            if not args.etcd_wal_root.is_dir():
                raise ValueError("not a directory")
        except (OSError, RuntimeError, ValueError):
            parser.error("--etcd-wal-root must be an existing directory")
    args.output = args.output.resolve()
    failures = []

    with ExitStack() as resources:
        if prebuilt_binaries is None:
            etcd = shutil.which("etcd")
            if not etcd:
                parser.error("etcd binary is required on PATH")
            args.output.mkdir(mode=0o700)
            binary_dir = Path(resources.enter_context(tempfile.TemporaryDirectory(prefix="dwe-capacity-bin-")))
            binaries = {"etcd": etcd}
            for command in ("worldd", "bot"):
                path = str(binary_dir / command)
                subprocess.run(["go", "build", "-trimpath", "-o", path, f"./cmd/{command}"], cwd=ROOT, check=True)
                binaries[command] = path
        else:
            if prebuilt_binaries.keys() != {"etcd", "worldd", "bot"}:
                raise ValueError("expected the three prebuilt capacity executables")
            binaries = {name: str(Path(binary).resolve(strict=True)) for name, binary in prebuilt_binaries.items()}
            args.output.mkdir(mode=0o700)
        options = {} if on_etcd_ready is None else {"on_etcd_ready": on_etcd_ready}
        if etcd_backend_root is not None:
            options["etcd_backend_root"] = Path(etcd_backend_root).resolve(strict=True)
        for scenario in args.scenarios:
            for count in args.workers:
                try:
                    if worker_group is not None:
                        options["worker_group"] = worker_group
                    run_case(args, scenario, count, binaries, **options)
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as err:
                    failures.append(f"{scenario}-{count}: {err}")
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    main()
