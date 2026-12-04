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
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

import capacity_studio_tls
import etcd_compaction
from capacity_receipts import durable_inventory
from capacity_resources import (
    ResourceTarget, add_resource_arguments, collect_resources, role_env_options, role_limits,
    validate_resource_arguments, write_resource_observation,
)
from motion_policy import TICK_VELOCITY_WAIT_FIELD, add_tick_velocity_wait_argument, tick_velocity_max_wait_ns
from workload_schedule import summarize_bot_schedule
from worker_cadence import (
    METRICS_RESPONSE_LIMIT, add_tick_arguments, collect_worker_ticks, validate_tick_arguments, write_worker_cadence,
)
from worker_profile import PROFILE_DEFAULT_SECONDS, PROFILE_MAX_SECONDS, capture_worker_cpu, write_worker_profile


ROOT = Path(__file__).resolve().parents[1]
NANOSECONDS_PER_MILLISECOND = 1_000_000
MAX_WORK_CACHE_ROWS = 131_072
MAX_SETUP_SPAWN_ROWS = 24  # protocol/mesh.MaxSetupSpawnRows
MAX_HYBRID_EVENT_MS = ((1 << 63) - 1) // NANOSECONDS_PER_MILLISECOND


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


def wait_sampled_bot(child, timeout):
    try:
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


def wait_ready(checks, open_endpoint=urlopen):
    deadline = time.monotonic() + 25
    pending = list(checks)
    while pending:
        for service, address in pending[:]:
            if service.poll() is not None:
                raise RuntimeError(f"process exited before readiness ({address})")
            try:
                with open_endpoint(address, timeout=0.4) as response:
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


def verified_supplier_delta(report, workers, snapshots, *, established=False):
    delta = report.get("supplier_delta")
    keys = ("frames", "changes", "resets", "fallback_snapshots")
    return (isinstance(delta, dict) and delta.keys() == set(keys) and
            all(type(delta[key]) is int and delta[key] >= 0 for key in keys) and
            delta["frames"] > 0 and delta["changes"] > 0 and (established or delta["resets"] >= workers) and
            delta["frames"] + delta["resets"] == workers * (snapshots - delta["fallback_snapshots"]))


def verified_established_aoi(report, workers, entities):
    evidence = report.get("mmo_established_aoi")
    first = report.get("mmo_first_frame_supplier")
    setup = report.get("setup", {})
    work = report.get("workload", {})
    if not all(isinstance(value, dict) for value in (evidence, first, setup, work)) or "error" in evidence:
        return False
    operations, formal = (phase.get("operations") for phase in (setup, work))
    if not isinstance(operations, dict) or not isinstance(formal, dict):
        return False
    op = operations.get("establish_aoi_frame")
    if not isinstance(op, dict) or not isinstance(op.get("latency_ns"), dict):
        return False
    start, end, elapsed, revision, rows = (evidence.get(key) for key in
                                          ("started_unix_ns", "finished_unix_ns", "elapsed_ns",
                                           "projection_revision", "rows"))
    formal_start = report.get("workload_started_unix_ns")
    transport = evidence.get("http", {})
    expected_warm = {"frames": 0, "changes": 0, "resets": workers, "fallback_snapshots": 0}
    warm = evidence.get("supplier")
    if not (isinstance(warm, dict) and isinstance(warm.get("delta"), dict) and
            type(warm.get("snapshots")) is int and warm["snapshots"] == 1 and warm["delta"] == expected_warm and
            all(type(count) is int for count in warm["delta"].values())):
        return False
    if not (isinstance(transport, dict) and all(
            type(transport.get(key)) is int and transport[key] >= minimum
            for key, minimum in (("requests", workers + 2), ("request_payload_bytes", 1), ("response_payload_bytes", 1)))):
        return False
    delta = first.get("delta")
    formal_delta = report.get("supplier_delta")
    if not (isinstance(delta, dict) and delta.keys() == expected_warm.keys() and
            all(type(count) is int and count >= 0 for count in delta.values()) and
            type(first.get("snapshots")) is int and first["snapshots"] == 1 and
            delta["frames"] == workers and delta["resets"] == delta["fallback_snapshots"] == 0 and
            isinstance(formal_delta, dict) and
            all(type(formal_delta.get(key)) is int and formal_delta[key] >= count for key, count in delta.items())):
        return False
    return (all(type(value) is int for value in (start, end, elapsed, revision, rows, formal_start, setup.get("elapsed_ns"),
                                                report.get("mmo_setup_projection_revision"), op.get("attempts"), op.get("errors"))) and
            0 < start <= end <= formal_start and 0 < elapsed <= setup["elapsed_ns"] and
            revision > 0 and revision == report["mmo_setup_projection_revision"] and rows == entities and
            op["attempts"] == 1 and op["errors"] == 0 and
            op["latency_ns"] == {key: elapsed for key in ("p50", "p95", "p99", "p99_9", "max")} and
            "establish_aoi_frame" not in formal)


def is_fixed_walk_100k_batch_trial(args):
    return (args.scenarios == ["mmo"] and args.workers == [8] and args.etcd_members == 3 and
            args.entities == 100_000 and args.observers == args.movers == 5_000 and args.mmo_distribution == "walk" and
            args.batch_aoi and args.sticky_motion_page_wire_v2 and args.tick_hz == 20 and args.duration == "600s" and
            args.round_interval == "5s" and args.etcd_retention_seconds == 30 and args.etcd_wal_root is not None and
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
    if getattr(args, "sticky_motion_stamped_cold_reuse", False) and not (
            getattr(args, "sticky_motion_scalar_cold_inventory", False) and
            getattr(args, "sticky_motion_sharded_cold_roster", False) and
            getattr(args, "durable_sparse_projection", False)):
        raise ValueError("--sticky-motion-stamped-cold-reuse requires scalar and sharded cold inventory and sparse projection")
    if getattr(args, "sticky_motion_stamped_scope_reuse", False) and not getattr(args, "sticky_motion_stamped_cold_reuse", False):
        raise ValueError("--sticky-motion-stamped-scope-reuse requires --sticky-motion-stamped-cold-reuse")
    if guard_reuse and not (
            page_guards and getattr(args, "sticky_motion_base_hints", False)):
        raise ValueError("--sticky-motion-guard-reuse requires --sticky-motion-page-guards and --sticky-motion-base-hints")
    tick_velocity = getattr(args, "sticky_motion_tick_velocity", False)
    velocity_limit = getattr(args, "sticky_motion_tick_velocity_limit", 0)
    if velocity_limit and (velocity_limit not in (24, 28) or not tick_velocity
                           or not getattr(args, "sticky_motion_wide_pages", False)):
        raise ValueError("--sticky-motion-tick-velocity-limit 24 or 28 requires wide guarded V2 and --sticky-motion-tick-velocity")
    if getattr(args, "sticky_motion_tick_velocity_cohorts", False) and (
            velocity_limit != 28 or not all(getattr(args, key, False) for key in (
                "sticky_motion_large_page_guard_batch", "sticky_motion_guarded_stop_batch", "sticky_motion_cold_velocity_batch"))):
        raise ValueError("--sticky-motion-tick-velocity-cohorts requires the wide 28-input guarded stop and cold batches")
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
    if getattr(args, "sticky_motion_fuse_cold_velocity", False) and not (
            getattr(args, "sticky_motion_cold_guard_rebase", False)
            and getattr(args, "sticky_motion_guarded_stop_batch", False)):
        raise ValueError("--sticky-motion-fuse-cold-velocity requires cold guard rebase and guarded stops")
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
                   "sticky_motion_scalar_cold_inventory", "sticky_motion_stamped_cold_reuse", "sticky_motion_stamped_scope_reuse",
                   "sticky_motion_roster_stamp", "sticky_motion_cold_velocity_batch",
                   "sticky_motion_compact_velocity_receipts", "sticky_motion_lossless_pages",
                   "sticky_motion_guarded_stop_batch", "sticky_motion_guarded_overlay_prune", "sticky_motion_guarded_velocity_precheck",
                   "sticky_motion_guarded_velocity_plan_reuse",
                   "sticky_motion_roster_watch_floor", "sticky_motion_ack_roster_stamp", "sticky_motion_cold_guard_rebase",
                   "sticky_motion_sharded_cold_roster", "sticky_motion_tick_velocity_cohorts", "sticky_motion_fuse_cold_velocity"):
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

    def bounds(left, right):
        return {"Min": point(left, 0), "Max": point(right, args.world_size)}

    assignments = [
        {"node": f"node-{i}", "cell": f"cell-{i}",
         "bounds": bounds(args.world_size * i / count, args.world_size * (i + 1) / count)}
        for i in range(count)
    ]
    config = {
        "world": "capacity", "space": "overworld", "bounds": bounds(0, args.world_size),
        "assignments": assignments, "chunk_size": args.chunk_size, "index_size": args.chunk_size,
        "tick_interval": round(1_000_000_000 / args.tick_hz), "event_limit": 256,
        "history_limit": 256, "cache_limit": 512, "cache_max_age": 150_000_000,
        "simulation_mode": "event" if scenario == "slg" else "hybrid",
        "replica_spatial_index": getattr(args, "replica_spatial_index", False),
        "secret": secrets.token_urlsafe(32), "client_token": secrets.token_urlsafe(32),
    }
    if getattr(args, "durable_sticky_ownership", False):
        config["durable_sticky_ownership"] = True
    if scenario == "mmo" and getattr(args, "mmo_setup_spawn_batch", False):
        config["durable_setup_spawn_batch"] = True
        config["admin_token"] = secrets.token_urlsafe(32)
    if getattr(args, "durable_sparse_projection", False):
        config["durable_sparse_projection"] = True
    for policy in ("etcd_leader_read_preference", "etcd_leader_write_preference"):
        if getattr(args, policy, False):
            config[policy] = True
    if scenario == "mmo":
        if getattr(args, "replica_supplier_snapshot", False):
            config["replica_supplier_snapshot"] = True
            if getattr(args, "replica_supplier_snapshot_delta", False):
                config["replica_supplier_snapshot_delta"] = True
        if getattr(args, "worker_tick_catchup", False):
            config["worker_tick_catchup"] = True
        if getattr(args, "sticky_motion_pages", False):
            config["sticky_motion_pages"] = True
        for policy in ("sticky_motion_base_hints", "sticky_motion_compact_read_fusion", "sticky_motion_prelock_read",
                       "sticky_motion_page_guards", "sticky_motion_page_wire_v2", "sticky_motion_guard_reuse",
                       "sticky_motion_guard_reuse_rebase", "sticky_motion_tick_velocity", "sticky_motion_guarded_route_hint",
                       "sticky_motion_large_page_guard_batch", "sticky_motion_wide_pages", "sticky_motion_sampled_page_guard_budget",
                       "sticky_motion_scalar_cold_inventory", "sticky_motion_stamped_cold_reuse", "sticky_motion_stamped_scope_reuse",
                       "sticky_motion_roster_stamp", "sticky_motion_cold_velocity_batch",
                       "sticky_motion_compact_velocity_receipts", "sticky_motion_lossless_pages",
                       "sticky_motion_guarded_stop_batch", "sticky_motion_guarded_overlay_prune", "sticky_motion_guarded_velocity_precheck",
                       "sticky_motion_guarded_velocity_plan_reuse",
                       "sticky_motion_roster_watch_floor", "sticky_motion_ack_roster_stamp", "sticky_motion_cold_guard_rebase",
                       "sticky_motion_sharded_cold_roster", "sticky_motion_tick_velocity_cohorts", "sticky_motion_fuse_cold_velocity"):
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
            if getattr(args, "durable_event_timer_topology_hint", False):
                config["durable_event_timer_topology_hint"] = True
    if scenario == "slg" and getattr(args, "event_anchored_plans", False):
        config["event_anchored_plans"] = True
    return config


def sample_metrics(dest, node_addresses, label):
    for i, address in enumerate(node_addresses):
        with urlopen("http://" + address + "/metrics", timeout=4) as response:
            (dest / f"worker-{i}-{label}.prom").write_bytes(response.read(2 << 20))


def fetch_worker_metrics(address, *, timeout=1):
    with urlopen("http://" + address + "/metrics", timeout=timeout) as response:
        raw = response.read(METRICS_RESPONSE_LIMIT + 1)
    if len(raw) > METRICS_RESPONSE_LIMIT:
        raise ValueError("Worker diagnostics exceeded the response limit")
    return raw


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
            targets.append(ResourceTarget(name, "etcd", store, endpoint, data_dir / name / "member/snap/db"))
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


def management_collection_evidence(ports, mode, secure=None):
    def get(origin, path, open_endpoint):
        limit = 2 << 20
        with open_endpoint(origin + "/management/v1/" + path, timeout=3) as response:
            body = response.read(limit + 1)
        if len(body) > limit:
            raise ValueError("Management proof exceeded the response budget")
        return json.loads(body)

    sources = []
    event_sample = trace_sample = False
    for index, address in enumerate(ports):
        origin = ("https://" if secure else "http://") + address
        opener = secure.worker_reader(index) if secure else urlopen
        caps = get(origin, "capabilities", opener)
        expected_events, expected_traces = mode != "off", mode == "events-and-traces"
        has_events = "native-events" in caps["queries"]
        has_traces = "trace-query" in caps["queries"]
        if (has_events, has_traces) != (expected_events, expected_traces):
            raise ValueError("Management did not advertise the requested collection settings")

        scope = {"world": caps["worldId"], "space": caps["spaces"][0]["id"]}
        event_url = "events?" + urlencode({**scope, "type": "command.committed", "limit": 64})
        evidence = {"source": caps["workerId"], "events": has_events, "traces": has_traces}
        if has_events:
            event_page = get(origin, event_url, opener)
            events = event_page["events"]
            if event_page["sourceId"] != caps["workerId"] or any(
                    event["eventOrigin"] != "native.runtime" or event["type"] != "command.committed" for event in events):
                raise ValueError("Management returned an unexpected event source or type")
            evidence["command_committed_samples"] = len(events)
            event_sample |= bool(events)
            if has_traces:
                for event in reversed(events):
                    trace = event.get("traceId")
                    if not trace or len(trace) != 32 or any(x not in "0123456789abcdef" for x in trace):
                        continue
                    try:
                        retained = get(origin, f"traces/{trace}?" + urlencode(scope), opener)
                    except HTTPError as err:
                        if err.code == 404:
                            continue
                        raise
                    if retained["traceId"] != trace or not retained["spans"]:
                        raise ValueError("Management trace disagreed with the actual command")
                    evidence.update(trace_id=trace, retained_spans=len(retained["spans"]))
                    trace_sample = True
                    break
        else:
            try:
                get(origin, event_url, opener)
            except HTTPError as err:
                if err.code != 501:
                    raise
                evidence["native_events_http_status"] = err.code
            else:
                raise ValueError("Management returned native events although collection was off")
        sources.append(evidence)
    if (mode != "off" and not event_sample) or (mode == "events-and-traces" and not trace_sample):
        raise ValueError("workload did not produce the requested native event and trace proofs")
    return {"mode": mode, "sources": sources, "validated_after_workload": True}


def run_case(args, scenario, workers, binaries):
    name = f"{scenario}-{workers}"
    dest = args.output / name
    dest.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory(prefix="dwe-capacity-") as data_dir, ExitStack() as services:
        wal_dir = None
        if args.etcd_wal_root is not None:
            wal_dir = Path(services.enter_context(tempfile.TemporaryDirectory(
                prefix="dwe-capacity-wal-", dir=args.etcd_wal_root)))
        studio_mode = getattr(args, "studio_observation", "runtime-only")
        management_enabled = studio_mode != "runtime-only"
        studio_collection = getattr(args, "studio_collection", None)
        studio_enabled = studio_mode in ("studio-idle", "studio-live")
        ports = addresses(2 * (args.etcd_members + workers) + workers * management_enabled + studio_enabled)
        store_clients = ports[:args.etcd_members]
        store_peers = ports[args.etcd_members:2 * args.etcd_members]
        worker_ports = ports[2 * args.etcd_members:]
        clients, diagnostics = worker_ports[:workers], worker_ports[workers:2 * workers]
        management_ports = worker_ports[2 * workers:3 * workers] if management_enabled else []
        data = Path(data_dir)
        linux_io_ms = getattr(args, "linux_io_sample_ms", 0)
        worker_runtime_ms = getattr(args, "worker_runtime_sample_ms", 0)
        etcd_mapping_ms = getattr(args, "etcd_mapping_sample_ms", 0)
        targets = [] if args.etcd_sample_ms or args.process_sample_ms or worker_runtime_ms or linux_io_ms or etcd_mapping_ms else None
        endpoints = start_etcd(services, binaries["etcd"], data, dest, store_clients, store_peers,
                               retention_seconds=args.etcd_retention_seconds, gomaxprocs=args.etcd_gomaxprocs,
                               targets=targets, wal_dir=wal_dir,
                               quota_backend_bytes=getattr(args, "etcd_quota_backend_bytes", None),
                               compaction_batch_limit=getattr(args, "etcd_compaction_batch_limit", None),
                               compaction_sleep_ms=getattr(args, "etcd_compaction_sleep_ms", None))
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
        studio_tls = (capacity_studio_tls.temporary_studio_tls(data / "studio-tls", workers, settings["world"])
                      if getattr(args, "studio_tls", False) else None)
        management_scheme = "https://" if studio_tls else "http://"
        checks = []
        for i, (address, ops) in enumerate(zip(clients, diagnostics)):
            command = [
                binaries["worldd"], "-mesh", str(config), "-node", f"node-{i}",
                "-listen", address, "-advertise", "http://" + address, "-store", store_urls,
                "-ops-listen", ops,
            ]
            if management_enabled:
                command.extend(("-management-listen", management_ports[i]))
            if studio_tls:
                command.extend(studio_tls.worker_flags(i))
            if studio_collection == "off":
                command.append("-management-events=false")
            elif studio_collection == "events-and-traces":
                command.append("-management-traces")
            if i == args.profile_worker:
                command.append("-pprof")
            service = services.enter_context(process(command, dest / f"worker-{i}.log",
                                                     **role_env_options(args.worker_gomaxprocs)))
            if targets is not None:
                worker_report = None
                if worker_runtime_ms:
                    scope = urlencode({"world": settings["world"], "space": settings["space"]})
                    worker_report = management_scheme + management_ports[i] + "/management/v1/diagnostics?" + scope
                opener = studio_tls.worker_reader(i) if studio_tls and worker_report else urlopen
                targets.append(ResourceTarget(f"node-{i}", "worker", service, worker_report, open_endpoint=opener))
            checks.append((service, "http://" + address + "/readyz"))
        wait_ready(checks)
        studio_origin = ""
        if studio_enabled:
            studio_address = ports[-1]
            studio_origin = management_scheme + studio_address
            studio = [binaries["studiod"], "-listen", studio_address]
            if studio_tls:
                studio.extend(studio_tls.studio_flags(management_ports, endpoints[0]))
            else:
                for endpoint in management_ports:
                    studio.extend(("-runtime", management_scheme + endpoint))
            studio_process = services.enter_context(process(studio, dest / "studiod.log"))
            if targets is not None:
                targets.append(ResourceTarget("studio", "studio", studio_process))
            studio_ready = [(studio_process, studio_origin + "/studio/v1/capabilities")]
            if studio_tls:
                wait_ready(studio_ready, studio_tls.studio_reader)
                studio_tls.verify_viewer(studio_origin)
            else:
                wait_ready(studio_ready)
        sample_metrics(dest, diagnostics, "before")
        inventory_before = None
        if getattr(args, "etcd_receipt_inventory", False):
            inventory_before = durable_inventory(endpoints[0], settings["world"], settings["space"])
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
            if getattr(args, "mmo_setup_spawn_batch", False):
                bot.append("-mmo-setup-spawn-batch")
            if getattr(args, "mmo_established_aoi", False):
                bot.append("-mmo-established-aoi")
            if getattr(args, "guarded_input_http_trace", False):
                bot.append("-guarded-input-http-trace")
        else:
            if args.slg_focused_cameras:
                bot.append("-slg-focused-cameras")
            if args.slg_chunk_coverage:
                bot.append("-slg-chunk-coverage")
            if args.slg_retained_observation:
                bot.append("-slg-retained-observation")
            if troop_parallelism := getattr(args, "slg_troop_parallelism", 0):
                bot.extend(("-slg-troop-parallelism", str(troop_parallelism)))
        worker_diagnostics = {f"node-{i}": address for i, address in enumerate(diagnostics)}
        profile = None
        resource_capture = None
        timed_out = False
        report = {}
        studio_probe, management_probe = None, None
        try:
            with ExitStack() as capture:
                if args.tick_sample_ms:
                    capture.enter_context(collect_worker_ticks(
                        dest / "worker-ticks.jsonl", worker_diagnostics, args.tick_sample_ms,
                        lambda name: fetch_worker_metrics(worker_diagnostics[name]),
                    ))
                if args.profile_worker is not None or targets is not None or studio_mode in ("studio-live", "management-active"):
                    marker = Path(data_dir) / "workload-start"
                    bot.extend(("-workload-start-file", str(marker)))
                if studio_mode == "studio-live":
                    probe = [
                        binaries["studio-capacity-stream"], "-origin", studio_origin, "-start-file", str(marker),
                        "-consumers", str(args.studio_consumers), "-viewport-fraction", str(args.studio_viewport_fraction),
                        "-center-entity", str(args.studio_center_entity), "-viewport", args.studio_viewport,
                        "-observation-timeout", f"{args.timeout + 1}s",
                    ]
                    if studio_tls:
                        probe.extend(studio_tls.probe_flags())
                    studio_probe = capture.enter_context(process(probe, dest / "studio-stream.json"))
                if studio_mode == "management-active":
                    probe = [
                        binaries["studio-capacity-management"], "-origins", ",".join("http://" + p for p in management_ports),
                        "-start-file", str(marker), "-viewport-fraction", str(args.studio_viewport_fraction),
                        "-timeout", f"{args.timeout + 1}s",
                    ]
                    management_probe = capture.enter_context(process(probe, dest / "management-poll.json"))
                if args.profile_worker is not None:
                    profile = capture.enter_context(capture_worker_cpu(
                        args.profile_worker, diagnostics[args.profile_worker], args.profile_seconds, marker,
                    ))
                result = capture.enter_context((dest / "report.json").open("w"))
                log = capture.enter_context((dest / "bot.log").open("w"))
                bot_environment = role_env_options(args.bot_gomaxprocs)
                if targets is None:
                    completed = subprocess.run(bot, cwd=ROOT, stdout=result, stderr=log, timeout=args.timeout,
                                               **bot_environment)
                else:
                    with subprocess.Popen(bot, cwd=ROOT, stdout=result, stderr=log, **bot_environment) as child:
                        targets.append(ResourceTarget("bot", "bot", child))
                        try:
                            options = {"linux_io_ms": linux_io_ms} if linux_io_ms else {}
                            if worker_runtime_ms:
                                options["worker_runtime_ms"] = worker_runtime_ms
                            if etcd_mapping_ms:
                                options["etcd_mapping_ms"] = etcd_mapping_ms
                            with collect_resources(marker, targets, args.etcd_sample_ms, args.process_sample_ms,
                                                   **options) as resource_capture:
                                status, timed_out = wait_sampled_bot(child, args.timeout)
                                completed = subprocess.CompletedProcess(bot, status)
                        except BaseException:
                            child.kill()
                            raise
            sample_metrics(dest, diagnostics, "after")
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
                        if settings.get("durable_event_timer_topology_hint"):
                            report["durable_event_timer_topology_hint"] = True
                if settings.get("etcd_leader_read_preference"):
                    report["etcd_leader_read_preference"] = True
                if settings.get("etcd_leader_write_preference"):
                    report["etcd_leader_write_preference"] = True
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
                if settings.get("replica_supplier_snapshot"):
                    report["replica_supplier_snapshot"] = True
                if settings.get("replica_supplier_snapshot_delta"):
                    report["replica_supplier_snapshot_delta"] = True
                report["replica_spatial_index"] = settings.get("replica_spatial_index", False)
                if management_enabled:
                    report["studio_observation"] = studio_mode
                    if studio_enabled:
                        report["studio_transport"] = "production_mtls" if studio_tls else "loopback_http"
                if studio_mode == "studio-live":
                    report["studio_viewport"] = args.studio_viewport
                report.update(motion_page_report(args, settings))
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
            summary = write_worker_cadence(dest, report, worker_diagnostics, args.tick_sample_ms, args.min_worker_tick_hz)
            gate_failures = summary.get("gate", {}).get("failures", [])
        if timed_out:
            raise RuntimeError(f"bot exceeded its {args.timeout}s process budget, see {dest / 'report.json'}")
        if completed.returncode != 0:
            raise RuntimeError(f"bot exited with status {completed.returncode}, see {dest / 'bot.log'}")
        if studio_probe is not None:
            stream_path = dest / "studio-stream.json"
            if studio_probe.returncode != 0:
                raise RuntimeError(f"Studio viewport probe exited with status {studio_probe.returncode}, see {stream_path}")
            stream = json.loads(stream_path.read_text())
            if not (stream["workloadStartNs"] == report["workload_started_unix_ns"] and
                    stream["windowStartNs"] >= stream["workloadStartNs"] and
                    stream["windowStartNs"] + stream["elapsedNs"] >= report["workload_ended_unix_ns"]):
                raise RuntimeError(f"Studio did not observe through the end of the Bot workload, see {stream_path}")
        if management_probe is not None:
            probe_path = dest / "management-poll.json"
            if management_probe.returncode != 0:
                raise RuntimeError(f"Management viewport probe exited with status {management_probe.returncode}, see {probe_path}")
            polling = json.loads(probe_path.read_text())
            if not (polling["workloadStartNs"] == report["workload_started_unix_ns"] and
                    polling["windowStartNs"] >= polling["workloadStartNs"] and
                    polling["windowStartNs"] + polling["elapsedNs"] >= report["workload_ended_unix_ns"]):
                raise RuntimeError(f"Management polling did not cover the full Bot workload, see {probe_path}")
        if bot_failures:
            raise RuntimeError(f"Bot schedule gate failed ({', '.join(bot_failures)}), see {dest / 'bot-schedule.json'}")
        if studio_collection is not None:
            evidence = management_collection_evidence(management_ports, studio_collection, studio_tls)
            (dest / "management-collection.json").write_text(json.dumps(evidence, indent=2) + "\n")
        if settings.get("replica_supplier_snapshot"):
            snapshots = report.get("supplier_snapshots")
            if type(snapshots) is not int or snapshots <= 0 or snapshots != report.get("rounds_completed"):
                raise RuntimeError(f"supplier snapshots did not cover every completed round, see {dest / 'report.json'}")
            established = getattr(args, "mmo_established_aoi", False)
            if settings.get("replica_supplier_snapshot_delta") and not verified_supplier_delta(report, workers, snapshots,
                                                                                                established=established):
                raise RuntimeError(f"verified supplier deltas did not match the retained offer, see {dest / 'report.json'}")
            if established and not verified_established_aoi(report, workers, args.entities):
                raise RuntimeError(f"established AOI evidence did not prove a setup reset and warm first round, see {dest / 'report.json'}")
        if gate_failures:
            raise RuntimeError(f"Worker Tick gate failed ({', '.join(gate_failures)}), see {dest / 'worker-cadence.json'}")
        if profile_issue:
            profile_path = dest / f"worker-{args.profile_worker}-cpu-profile.json"
            raise RuntimeError(f"Worker CPU profile unavailable ({profile_issue}), see {profile_path}")
        if inventory_before is not None:
            inventory_after = durable_inventory(endpoints[0], settings["world"], settings["space"])
            if inventory_after["revision"] <= inventory_before["revision"]:
                raise RuntimeError("durable inventory did not advance during the real workload")
            inventory = {"version": "v1", "before": inventory_before, "after": inventory_after}
            (dest / "durable-inventory.json").write_text(json.dumps(inventory, indent=2) + "\n")
        print(f"{name}: {dest / 'report.json'}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for reports and logs")
    parser.add_argument("--workers", type=int, choices=(1, 2, 4, 8, 16), nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--studio-observation", choices=("runtime-only", "management-idle", "management-active", "studio-idle", "studio-live"),
                        default="runtime-only", help="switch the Studio observation phase for disposable Workers")
    parser.add_argument("--studio-collection", choices=("off", "events", "events-and-traces"),
                        help="verify the requested native capture on Workers with a Management listener")
    parser.add_argument("--studio-tls", action="store_true",
                        help="measure a disposable Production mTLS Studio and authenticated Workers")
    parser.add_argument("--studio-viewport", choices=("standard", "wide", "wide-motion"), default="standard",
                        help="negotiate a wide viewport and optional compact movement for live Studio sampling")
    parser.add_argument("--studio-consumers", type=int, choices=(1, 2, 3, 4), default=1)
    parser.add_argument("--studio-viewport-fraction", type=float, default=0.5,
                        help="sample a central viewport with this fraction of the Space width and height")
    parser.add_argument("--studio-center-entity", type=int, default=0,
                        help="center the live viewport on this actual entity at workload start")
    parser.add_argument("--etcd-members", type=int, choices=(1, 3), default=1,
                        help="number of local etcd voting members")
    parser.add_argument("--etcd-retention-seconds", type=int,
                        help="enable periodic etcd compaction in the temporary cluster with this history window")
    parser.add_argument("--etcd-quota-backend-bytes", type=int,
                        help="override the backend quota in bytes for each disposable etcd process")
    parser.add_argument("--etcd-receipt-inventory", action="store_true",
                        help="report bounded, revision-pinned durable key counts and bytes before and after the workload")
    etcd_compaction.add_arguments(parser)
    parser.add_argument("--etcd-wal-root", type=Path,
                        help="existing directory for disposable per-member etcd WALs; backend data stays in its usual directory")
    add_resource_arguments(parser)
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
    parser.add_argument("--replica-supplier-snapshot", action="store_true",
                        help="read MMO world snapshots from the explicitly configured authority suppliers")
    parser.add_argument("--replica-supplier-snapshot-delta", action="store_true",
                        help="retain bounded per-supplier baselines for full-world MMO observations")
    parser.add_argument("--mmo-established-aoi", action="store_true",
                        help="capture one full supplier frame after the MMO setup barrier, before the fixed workload")
    parser.add_argument("--guarded-input-http-trace", action="store_true",
                        help="report connection and first-byte timing for direct guarded MMO input requests")
    parser.add_argument("--replica-spatial-index", action="store_true",
                        help="index Mesh Worker replica candidates for selective reads and resets")
    parser.add_argument("--slg-focused-cameras", action="store_true",
                        help="use focused camera footprints in the SLG workload")
    parser.add_argument("--slg-chunk-coverage", action="store_true",
                        help="enable Chunk coverage for large SLG camera selections")
    parser.add_argument("--slg-retained-observation", action="store_true",
                        help="retain remote candidates across batched SLG camera queries")
    parser.add_argument("--aoi-limit", type=int, default=0, help="maximum authorized entities per MMO observer")
    parser.add_argument("--parallelism", type=int, default=1, help="maximum concurrent MMO inputs or observations per phase (1–256)")
    parser.add_argument("--npc-patrol", action="store_true", help="enable patrol for background MMO NPCs")
    parser.add_argument("--mmo-setup-spawn-batch", action="store_true",
                        help="batch stationary NPCs into bounded durable transactions in a fresh fixed MMO world")
    parser.add_argument("--scoped-work-index", action="store_true", help="read durable tick records by Worker ownership")
    parser.add_argument("--revisioned-work-index", action="store_true", help="enable revisioned cold record reuse in the temporary store")
    parser.add_argument("--work-cache-rows", type=int, default=0,
                        help=f"override the revisioned Worker cold cache row limit (1–{MAX_WORK_CACHE_ROWS}, 0 uses the default)")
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
                        help="prefer the observed etcd leader for linearizable reads with exactly three voters")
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
    parser.add_argument("--sticky-motion-stamped-cold-reuse", action="store_true",
                        help="reuse the bounded stationary Tick layout after a fresh identical roster proof")
    parser.add_argument("--sticky-motion-stamped-scope-reuse", action="store_true",
                        help="recheck only bounded membership exceptions with the same proved complete roster")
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
    parser.add_argument("--sticky-motion-fuse-cold-velocity", action="store_true",
                        help="share one guarded durable transaction with a compatible cold start cohort")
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
    parser.add_argument("--sticky-motion-tick-velocity-cohorts", action="store_true",
                        help="admit up to 48 inputs across distinct physical cohorts with the same transaction budgets")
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
    parser.add_argument("--durable-event-timer-topology-hint", action="store_true",
                        help="reuse the observed topology for cross-cell V5 timers")
    parser.add_argument("--durable-event-timer-activation", action="store_true",
                        help="publish due timer handoffs without the forwarding write")
    parser.add_argument("--event-anchored-plans", action="store_true",
                        help="commit anchored plans on the durable SLG ingress without a second authority read")
    parser.add_argument("--world-size", type=int, default=4096)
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
    args = parser.parse_args()
    try:
        validate_motion_page_arguments(args)
        compaction = etcd_compaction.tuning(args.etcd_compaction_batch_limit, args.etcd_compaction_sleep_ms)
        if compaction and not (is_standard_cross_10k(args) or is_fixed_walk_100k_batch_trial(args)):
            raise ValueError("etcd compaction tuning requires the 10k cross-all MMO or the fixed guarded 100k walk batch trial")
    except ValueError as err:
        parser.error(str(err))
    if args.worker_runtime_sample_ms and args.studio_observation == "runtime-only":
        parser.error("--worker-runtime-sample-ms requires an active Management listener")
    if args.etcd_retention_seconds is not None and args.etcd_retention_seconds <= 0:
        parser.error("--etcd-retention-seconds must be positive")
    if args.etcd_quota_backend_bytes is not None and args.etcd_quota_backend_bytes <= 0:
        parser.error("--etcd-quota-backend-bytes must be positive")
    if args.etcd_leader_write_preference and not args.etcd_leader_read_preference:
        parser.error("--etcd-leader-write-preference requires --etcd-leader-read-preference")
    if args.etcd_leader_read_preference and args.etcd_members != 3:
        parser.error("--etcd-leader-read-preference requires exactly three etcd voters")
    if args.replica_supplier_snapshot and ("mmo" not in args.scenarios or not args.batch_aoi or
                                           not args.durable_sticky_ownership or args.observers <= 0):
        parser.error("--replica-supplier-snapshot requires durable sticky MMO with batched observers")
    if args.replica_supplier_snapshot_delta and not args.replica_supplier_snapshot:
        parser.error("--replica-supplier-snapshot-delta requires --replica-supplier-snapshot")
    if args.mmo_established_aoi and ("mmo" not in args.scenarios or not args.mmo_setup_spawn_batch or
                                     not args.replica_supplier_snapshot_delta or not args.batch_aoi or
                                     args.samples is not None or args.round_interval is None):
        parser.error("--mmo-established-aoi requires fixed-duration batched MMO, ordered durable setup and supplier delta")
    if args.guarded_input_http_trace and "mmo" not in args.scenarios:
        parser.error("--guarded-input-http-trace requires mesh MMO")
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
    if not 0 <= args.work_cache_rows <= MAX_WORK_CACHE_ROWS or (args.work_cache_rows and not args.revisioned_work_index):
        parser.error(f"--work-cache-rows must be zero or 1–{MAX_WORK_CACHE_ROWS} with --revisioned-work-index")
    if args.mmo_setup_spawn_batch and ("mmo" not in args.scenarios or not args.revisioned_work_index or
                                      not args.durable_sticky_ownership or args.npc_patrol or
                                      args.entities <= max(args.observers, args.movers)):
        parser.error("--mmo-setup-spawn-batch requires stationary NPCs, MMO, fixed sticky ownership and revisioned work indexing")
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
    if args.durable_event_timer_topology_hint and not args.durable_event_timer_target_finalize:
        parser.error("--durable-event-timer-topology-hint requires --durable-event-timer-target-finalize")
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
    if "slg" not in args.scenarios and args.slg_focused_cameras:
        parser.error("--slg-focused-cameras requires an SLG scenario")
    if "slg" not in args.scenarios and args.slg_chunk_coverage:
        parser.error("slg-chunk-coverage requires an SLG scenario")
    if args.slg_retained_observation and ("slg" not in args.scenarios or not args.batch_aoi):
        parser.error("--slg-retained-observation requires an SLG scenario and --batch-aoi")
    if args.slg_troop_parallelism and ("slg" not in args.scenarios or args.slg_distribution not in ("pan", "zoom")):
        parser.error("--slg-troop-parallelism requires an SLG pan or zoom scenario")
    if min(args.entities, args.observers, args.world_size, args.chunk_size, args.timeout) < 1 or not 1 <= args.tick_hz <= 1000:
        parser.error("entities, observers, sizes and timeout must be positive and tick-hz must be 1–1000")
    if args.studio_observation in ("studio-live", "management-active") and args.timeout >= 3600:
        parser.error("the Studio observation must fit within the one-hour probe lifetime")
    if args.movers < 0 or args.movers > args.entities:
        parser.error("movers must be between zero and entities")
    if args.world_size % (args.chunk_size * max(args.workers)):
        parser.error("worker stripes must contain whole chunks")
    if len(set(args.workers)) != len(args.workers) or len(set(args.scenarios)) != len(args.scenarios):
        parser.error("repeat trials with separate output directories")
    if args.studio_collection is not None and args.studio_observation == "runtime-only":
        parser.error("--studio-collection requires a Management listener for the comparison")
    if args.studio_tls and (not args.studio_observation.startswith("studio-") or min(args.workers) < 2):
        parser.error("--studio-tls requires a Studio phase and at least two Workers")
    if args.studio_observation.startswith("studio-") and max(args.workers) > 8:
        parser.error("Studio attaches up to eight Worker sources")
    if args.studio_observation == "management-active" and (min(args.workers) < 2 or max(args.workers) > 8):
        parser.error("independent Management polling needs two to eight durable Workers")
    if args.studio_viewport != "standard" and args.studio_observation != "studio-live":
        parser.error("--studio-viewport requires live Studio observation")
    if not 0 < args.studio_viewport_fraction <= 1:
        parser.error("Studio viewport fraction must be positive and at most one")
    if not 0 <= args.studio_center_entity < 1 << 64 or args.studio_center_entity and args.studio_observation != "studio-live":
        parser.error("Studio viewport centering requires a valid entity ID and live observation")
    if args.etcd_wal_root is not None:
        try:
            args.etcd_wal_root = args.etcd_wal_root.resolve(strict=True)
            if not args.etcd_wal_root.is_dir():
                raise ValueError("not a directory")
        except (OSError, RuntimeError, ValueError):
            parser.error("--etcd-wal-root must be an existing directory")
    etcd = shutil.which("etcd")
    if not etcd:
        parser.error("etcd binary is required on PATH")
    args.output = args.output.resolve()
    args.output.mkdir(mode=0o700)
    failures = []
    with tempfile.TemporaryDirectory(prefix="dwe-capacity-bin-") as binary_dir:
        binaries = {"etcd": etcd}
        commands = {"worldd": "./cmd/worldd", "bot": "./cmd/bot"}
        if args.studio_observation.startswith("studio-"):
            commands["studiod"] = "./cmd/studiod"
        if args.studio_observation == "studio-live":
            commands["studio-capacity-stream"] = "tools/studio-capacity-stream.go"
        if args.studio_observation == "management-active":
            commands["studio-capacity-management"] = "tools/studio-capacity-management.go"
        for command, source in commands.items():
            path = str(Path(binary_dir) / command)
            subprocess.run(["go", "build", "-trimpath", "-o", path, source], cwd=ROOT, check=True)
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
