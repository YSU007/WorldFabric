#!/usr/bin/env python3
"""Stage and verify fixed-offer Linux durable scaling runs on one Docker host."""

import argparse
from decimal import Decimal
from hashlib import file_digest
import json
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
from uuid import uuid4

import etcd_compaction
import linux_io


NS = 1_000_000_000
WORKERS = (1, 2, 4, 8)
TICK_RATES = (10, 20, 30)
PROFILES = ("mmo", "slg")
RETENTION = 30
QUOTA_BYTES = 6 * 1024**3
CAPACITY_TOOL = Path("tools/capacity.py")
ORDINARY_FIXTURE = "single-linux-host-ordinary-volume"
BTRFS_NOCOW_FIXTURE = "single-linux-host-btrfs-nocow"
NOCOW_CAPTURE = "DWE_CAPTURE_BTRFS_NOCOW_AFTER=1"
NOCOW_AFTER = "nocow-files-after.json"


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")


def sha256(path):
    with path.open("rb") as source:
        return file_digest(source, "sha256").hexdigest()


def plan_capacity_overlay(plan, source):
    if plan.get("fixture") == BTRFS_NOCOW_FIXTURE or any(
            arm.get("compaction_tuning") for arm in plan["arms"].values()):
        driver = Path(__file__).resolve().parent.parent / CAPACITY_TOOL
        plan["capacity_tool_overlay"] = {
            "path": str(CAPACITY_TOOL),
            "source_sha256": sha256(source / CAPACITY_TOOL),
            "sha256": sha256(driver),
        }


def stage_capacity_overlay(root, fixture, plan):
    overlay = plan.get("capacity_tool_overlay")
    if overlay is None:
        return
    target = fixture / CAPACITY_TOOL
    driver = Path(__file__).resolve().parent.parent / CAPACITY_TOOL
    source = driver.read_bytes()
    if sha256(target) != overlay["source_sha256"] or sha256(driver) != overlay["sha256"]:
        raise ValueError("capacity tool source changed between planning and staging")
    target.write_bytes(source)
    build_path = root / "build.json"
    build = json.loads(build_path.read_text())
    build["capacity_tool_overlay"] = overlay
    write_json(build_path, build)
    check_capacity_overlay(root, plan, build)


def check_capacity_overlay(root, plan, build):
    overlay = plan.get("capacity_tool_overlay")
    if plan.get("fixture") != BTRFS_NOCOW_FIXTURE and not any(
            arm.get("compaction_tuning") for arm in plan["arms"].values()):
        if overlay is not None or "capacity_tool_overlay" in build:
            raise ValueError("the control arm unexpectedly overlaid the capacity tool")
        return
    if (not isinstance(overlay, dict) or overlay.keys() != {"path", "source_sha256", "sha256"} or
            build.get("capacity_tool_overlay") != overlay or overlay["path"] != str(CAPACITY_TOOL) or
            not re.fullmatch(r"[0-9a-f]{64}", overlay["source_sha256"]) or
            sha256(root / "fixture" / CAPACITY_TOOL) != overlay["sha256"]):
        raise ValueError("staged capacity tool digest disagrees with the treatment plan")


def make_plan(args, wal):
    compaction = etcd_compaction.tuning(args.etcd_compaction_batch_limit, args.etcd_compaction_sleep_ms)
    v2 = args.mmo_motion_storage == "guarded-v2"
    linux_io.validate_interval(args.linux_io_sample_ms)
    if args.linux_io_sample_ms and (not v2 or "mmo" not in args.profiles):
        raise ValueError(f"{linux_io.FLAG} requires MMO with guarded-v2 motion storage")
    motion_layout = ({"compare_motion_pages": True, "sticky_motion_pages": True,
                      "sticky_motion_base_hints": True, "sticky_motion_page_guards": True,
                      "sticky_motion_page_wire_v2": True, "sticky_motion_guard_reuse": True,
                      "sticky_motion_guarded_route_hint": True, "sticky_motion_tick_velocity": True,
                      "sticky_motion_guard_reuse_rebase": True}
                     if v2 else {"sticky_motion_marker_prefetch": True})
    first = wal.mmo_capacity_args(
        "durable-cross-10k" if v2 else "durable-cross",
        retention_seconds=RETENTION, quota_backend_bytes=QUOTA_BYTES,
        etcd_leader_read_preference=True, durable_motion_ack_velocity=True,
        durable_sticky_ownership=True, sticky_motion_marker_delta=True, **motion_layout,
    )
    first.extend(("--process-sample-ms", "2000"))
    if args.mmo_worker_tick_catchup:
        first.append("--worker-tick-catchup")
    if args.mmo_leader_write:
        first.append("--etcd-leader-write-preference")
    if args.mmo_marker_watch:
        first.append("--sticky-motion-marker-watch")
    if args.mmo_large_page_guard_batch:
        first.append("--sticky-motion-large-page-guard-batch")
    if args.mmo_sparse_projection:
        first.append("--durable-sparse-projection")
    if args.mmo_wide_pages:
        first.append("--sticky-motion-wide-pages")
    if args.mmo_tick_velocity_limit:
        first.extend(("--sticky-motion-tick-velocity-limit", str(args.mmo_tick_velocity_limit)))
    if args.mmo_guarded_stop_batch:
        first.append("--sticky-motion-guarded-stop-batch")
    if args.mmo_guarded_overlay_prune:
        first.append("--sticky-motion-guarded-overlay-prune")
    if args.mmo_guarded_velocity_precheck:
        first.append("--sticky-motion-guarded-velocity-precheck")
    if args.mmo_guarded_velocity_plan_reuse:
        first.append("--sticky-motion-guarded-velocity-plan-reuse")
    if args.mmo_cold_velocity_batch:
        first.append("--sticky-motion-cold-velocity-batch")
    if args.mmo_ack_roster_stamp:
        first.append("--sticky-motion-ack-roster-stamp")
    if args.mmo_sharded_cold_roster:
        first.append("--sticky-motion-sharded-cold-roster")
    if args.mmo_cold_guard_rebase:
        first.append("--sticky-motion-cold-guard-rebase")
    if args.mmo_roster_watch_floor:
        first.append("--sticky-motion-roster-watch-floor")
    if args.mmo_roster_stamp:
        first.append("--sticky-motion-roster-stamp")
    if args.mmo_compact_velocity_receipts:
        first.append("--sticky-motion-compact-velocity-receipts")
    if args.mmo_lossless_motion_pages:
        first.append("--sticky-motion-lossless-pages")
    if args.mmo_scalar_cold_inventory:
        first.append("--sticky-motion-scalar-cold-inventory")
    second = wal.slg_capacity_args(
        "intermediate", event_work_marker_delta=True, event_timer_work_cache=True,
        event_settled_work_cache=True, event_work_marker_watch=True, event_anchored_plans=True,
        event_deadline_work_index=True, durable_event_timer_transfer=True,
        durable_event_timer_activation=True, durable_sticky_ownership=True,
    )
    second.extend(("--etcd-retention-seconds", str(RETENTION), "--etcd-quota-backend-bytes", str(QUOTA_BYTES)))
    plan = {"fixture": BTRFS_NOCOW_FIXTURE if args.btrfs_nocow else ORDINARY_FIXTURE, "arms": {}}
    for profile in args.profiles:
        if profile == "mmo":
            base, duration, interval = first, args.mmo_seconds, 5
            timeout = duration + args.mmo_setup_budget_seconds
        else:
            base, duration, interval, timeout = second, args.slg_seconds, 60, args.slg_seconds + 420
        for hz in args.tick_hz:
            for workers in args.workers:
                argv = base.copy()
                updates = {"--workers": workers, "--tick-hz": hz, "--min-worker-tick-hz": hz * 9 // 10,
                           "--duration": f"{duration}s", "--timeout": timeout}
                if profile == "mmo":
                    updates.update({"--entities": args.mmo_entities, "--movers": args.mmo_movers,
                                    "--observers": args.mmo_observers, "--parallelism": args.mmo_parallelism,
                                    "--mmo-distribution": args.mmo_distribution})
                for flag, value in updates.items():
                    argv[argv.index(flag) + 1] = str(value)
                if profile == "mmo" and args.mmo_work_cache_rows:
                    argv.extend(("--work-cache-rows", str(args.mmo_work_cache_rows)))
                io_interval = args.linux_io_sample_ms if profile == "mmo" else 0
                if io_interval:
                    argv.extend((linux_io.FLAG, str(io_interval)))
                if compaction:
                    argv.extend(etcd_compaction.capacity_args(compaction))
                name = f"{profile}-{hz}hz-{workers}"
                plan["arms"][name] = {"profile": profile, "tick_hz": hz, "workers": workers,
                                      "duration_seconds": duration, "round_seconds": interval, "argv": argv}
                if compaction:
                    plan["arms"][name]["compaction_tuning"] = compaction
                if io_interval:
                    plan["arms"][name]["linux_io_sample_ms"] = io_interval
    return plan


def run_arm(wal, fixture, output, argv, *, btrfs_nocow=False):
    output.mkdir(mode=0o700)
    token = ("dwe-wal-" if btrfs_nocow else "dwe-scale-") + uuid4().hex
    treatment = wal.BTRFS_NOCOW_TREATMENT if btrfs_nocow else "disk"
    capture = ["-e", NOCOW_CAPTURE] if btrfs_nocow else []
    backend, journal = f"{token}-data", f"{token}-wal"
    command = [
        "docker", "run", "--rm", "--pull", "never", "--name", token,
        "--network", "none", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--init",
        "--mount", f"type=bind,src={fixture},dst=/fixture,readonly",
        "--mount", f"type=bind,src={output},dst=/evidence",
        "--mount", f"type=volume,src={backend},dst={wal.BACKEND},volume-nocopy",
        "--mount", f"type=volume,src={journal},dst={wal.WAL},volume-nocopy",
        "-e", f"TMPDIR={wal.BACKEND}", "-e", "GOMAXPROCS=4",
        "-e", "PATH=/fixture/bin:/usr/local/bin:/usr/bin:/bin", "-e", "PYTHONDONTWRITEBYTECODE=1",
        *capture,
        "--entrypoint", "/bin/sh", wal.PYTHON, "-ec", wal.ENTRYPOINT, "capacity", treatment, *argv,
    ]
    write_json(output / "command.json", command)
    created = []
    try:
        for volume in (backend, journal):
            if wal.check(["docker", "volume", "create", "--label", f"dwe.wal-fixture={token}", volume],
                         timeout=20) != volume:
                raise ValueError("unexpected test volume identity")
            created.append(volume)
        print(f"{output.name} started", file=sys.stderr, flush=True)
        with (output / "capacity.log").open("w") as log:
            try:
                result = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
                                        timeout=int(argv[argv.index("--timeout") + 1]) + 80)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                subprocess.run(["docker", "rm", "-f", token], capture_output=True, timeout=20)
                raise
        (output / "capacity.exit").write_text(f"{result.returncode}\n")
        print(f"{output.name} exited {result.returncode}", file=sys.stderr, flush=True)
    finally:
        if created:
            removed = wal.check(["docker", "volume", "rm", *created], timeout=20).splitlines()
            if sorted(removed) != sorted(created):
                raise RuntimeError("a temporary benchmark volume was not confirmed as cleaned up")
            (output / "volumes-cleaned.txt").write_text("\n".join(removed) + "\n")


def exact_gauge(path, metric):
    matches = []
    for line in path.read_text().splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == metric:
            matches.append(int(parts[1]))
    if len(matches) != 1:
        raise ValueError(f"{path.name} requires exactly one {metric} sample")
    return matches[0]


def check_compaction_offer(arm, layout):
    configured = arm.get("compaction_tuning", {})
    if not isinstance(configured, dict):
        raise ValueError("invalid etcd compaction manifest")
    expected = etcd_compaction.tuning(configured.get("batch_limit"), configured.get("sleep_ms"))
    argv = arm["argv"]
    options = etcd_compaction.capacity_args(expected)
    base = argv[:-len(options)] if options else argv
    if configured != expected or (options and argv[-len(options):] != options) or etcd_compaction.has_capacity_args(base):
        raise ValueError("etcd compaction configuration differs from the declared fixed offer")
    etcd_compaction.check_manifest(layout, expected)
    if expected:
        for key, value in (("--etcd-retention-seconds", RETENTION), ("--etcd-quota-backend-bytes", QUOTA_BYTES)):
            if argv.count(key) != 1 or argv[argv.index(key) + 1:argv.index(key) + 2] != [str(value)]:
                raise ValueError(f"the etcd compaction treatment changed {key}")
        if (layout.get("auto_compaction") != {"mode": "periodic", "retention_seconds": RETENTION} or
                layout.get("quota_backend_bytes") != QUOTA_BYTES):
            raise ValueError("the etcd compaction treatment changed the retention or backend quota")


def check_compaction_retention(case, members):
    for member in members:
        with (case / f"etcd-{member['name']}.log").open() as stream:
            startup = next((row for line in stream if line.startswith("{") and
                            (row := json.loads(line)).get("msg") == "starting an etcd server"), {})
        if (startup.get("auto-compaction-mode"), startup.get("auto-compaction-retention"),
                startup.get("auto-compaction-interval"), startup.get("quota-backend-bytes")) != (
                "periodic", f"{RETENTION}s", f"{RETENTION}s", QUOTA_BYTES):
            raise ValueError(f"{member['name']} effective etcd retention or quota differs from the fixed offer")


def check_nocow_files(case, mounts, membership):
    observed = json.loads((case / NOCOW_AFTER).read_text())

    def checked(path, flags):
        if not isinstance(flags, str) or re.fullmatch(r"[A-Za-z-]+", flags) is None or "C" not in flags:
            raise ValueError(f"post-run NOCOW flag missing on {path}")

    if (not isinstance(observed, dict) or set(observed) != {"roots", "members"} or
            not isinstance(observed["roots"], dict) or set(observed["roots"]) !=
            {mounts["backend_mount"], mounts["wal_mount"]} or
            not isinstance(observed["members"], dict) or observed["members"].keys() != membership["members"].keys()):
        raise ValueError("post-run NOCOW evidence does not cover both volumes and all voters")
    for path, flags in observed["roots"].items():
        checked(path, flags)
    for name, voter in membership["members"].items():
        member = observed["members"][name]
        backend = PurePosixPath(voter["data_dir"]) / "member/snap/db"
        wal = PurePosixPath(voter["wal_dir"])
        expected = {str(backend), str(wal)}
        if not isinstance(member, dict) or not expected < set(member):
            raise ValueError(f"{name} post-run NOCOW evidence lacks its backend, WAL directory or WAL segment")
        for path in set(member) - expected:
            entry = PurePosixPath(path)
            if entry.parent != wal or not re.fullmatch(r"[0-9a-f]{16}-[0-9a-f]{16}\.wal", entry.name):
                raise ValueError(f"{name} post-run NOCOW evidence differs from its actual WAL directory")
        for path, flags in member.items():
            checked(path, flags)
    return observed


def check_linux_io_offer(arm):
    interval = arm.get("linux_io_sample_ms", 0)
    linux_io.validate_interval(interval)
    argv = arm["argv"]
    count = argv.count(linux_io.FLAG)
    expected = 1 if interval else 0
    if count != expected or any(arg.startswith(linux_io.FLAG + "=") for arg in argv):
        raise ValueError("Linux I/O option disagrees with the matrix plan")
    if interval:
        index = argv.index(linux_io.FLAG)
        if (arm["profile"] != "mmo" or "--sticky-motion-page-wire-v2" not in argv or
                argv[index + 1:index + 2] != [str(interval)]):
            raise ValueError("Linux I/O interval or profile disagrees with the matrix plan")
    return interval


def verify_linux_io(case, start, end, interval):
    if start is None or end is None:
        return {"status": "workload_not_started", "interval_ms": interval}
    try:
        observation = linux_io.verify_observation(case, start, end, interval)
        return {**observation, "observation_sha256": sha256(case / linux_io.OBSERVATION)}
    except (ArithmeticError, KeyError, OSError, TypeError, ValueError) as error:
        # A failed diagnostic remains visible without changing a capacity gate.
        return {"status": "invalid", "interval_ms": interval, "issue": str(error)}


def verify_arm(root, name, arm, build, verify, schedules, *, btrfs_nocow=False):
    profile, workers, hz = (arm[key] for key in ("profile", "workers", "tick_hz"))
    argv = arm["argv"]
    io_interval = check_linux_io_offer(arm)
    output = root / name
    case = output / "capacity" / f"{profile}-{workers}"
    if (output / "run-error.json").exists():
        raise ValueError(str(verify.read(output / "run-error.json")))
    def chosen(flag):
        return int(argv[argv.index(flag) + 1])

    duration, interval = arm["duration_seconds"] * NS, arm["round_seconds"] * NS
    rounds = len(range(0, duration, interval))
    entities, movers, observers = map(chosen, ("--entities", "--movers", "--observers"))
    minimum = Decimal(hz * 9 // 10)
    operations_path, schedule_path = (case / name for name in ("report.json", "bot-schedule.json"))
    run, recorded = verify.read(operations_path), verify.read(schedule_path)
    launch = verify.read(output / "command.json")
    verify.require(launch[launch.index("capacity") + 2:] == argv and
                   (chosen("--workers"), chosen("--tick-hz"), chosen("--min-worker-tick-hz")) ==
                   (workers, hz, int(minimum)), "command differs from the declared matrix offer")
    instance = launch[launch.index("--name") + 1]
    verify.require(set((output / "volumes-cleaned.txt").read_text().splitlines()) ==
                   {f"{instance}-data", f"{instance}-wal"}, "cleanup evidence differs from launch")
    layout_path = case / "etcd-layout.json"
    layout = verify.read(layout_path)
    check_compaction_offer(arm, layout)
    # check_cluster audits the actual startup arguments on every voter,
    # including the declared tuning and the native WAL sync configuration.
    membership = verify.check_cluster(case, layout, False)
    if arm.get("compaction_tuning"):
        check_compaction_retention(case, layout["configured_members"])
    mounts, _ = verify.check_mounts(output, name, layout, membership, build, btrfs_nocow=btrfs_nocow)
    if btrfs_nocow:
        verify.require(launch.count(NOCOW_CAPTURE) == 1 and launch[launch.index(NOCOW_CAPTURE) - 1] == "-e",
                       "NOCOW launch did not capture actual post-run file flags")
        mounts["nocow_after"] = check_nocow_files(case, mounts, membership)
    elif NOCOW_CAPTURE in launch or (case / NOCOW_AFTER).exists():
        raise ValueError("ordinary volume launch unexpectedly captured NOCOW flags")
    exit_code = int((output / "capacity.exit").read_text())
    computed = schedules.summarize_bot_schedule(run, None, 250)
    issues = list(computed["failures"])
    if recorded != computed:
        issues.append("schedule disagrees with recomputed Bot schedule")
    expected = {"scenario": profile, "backend": "mesh", "os": "linux", "architecture": build["fixture_goarch"],
                "world_nodes": workers, "cells": workers, "ingress_endpoints": workers,
                "entities_requested": entities, "entities_spawned": entities, "movers": movers, "observers": observers,
                "tick_interval_ns": round(NS / hz), "round_interval_ns": interval, "duration_requested_ns": duration,
                "rounds_requested": rounds, "rounds_completed": rounds, "paced": True, "batch_aoi": True,
                "chunk_size": chosen("--chunk-size"), "seed": chosen("--seed"),
                "distribution": argv[argv.index(f"--{profile}-distribution") + 1],
                "simulation_mode": "hybrid" if profile == "mmo" else "event"}
    if profile == "mmo":
        expected.update(aoi_limit=chosen("--aoi-limit"), parallelism=chosen("--parallelism"))
        if "--work-cache-rows" in argv:
            expected["work_cache_rows"] = chosen("--work-cache-rows")
        if "--sticky-motion-tick-velocity-limit" in argv:
            expected["sticky_motion_tick_velocity_limit"] = chosen("--sticky-motion-tick-velocity-limit")
    options = ("worker_tick_catchup", "durable_sticky_ownership", "etcd_leader_read_preference", "etcd_leader_write_preference",
               "durable_motion_ack_velocity",
               "sticky_motion_marker_delta", "sticky_motion_marker_prefetch", "sticky_motion_marker_watch",
               "compare_motion_pages",
               "sticky_motion_pages", "sticky_motion_base_hints", "sticky_motion_page_guards",
               "sticky_motion_page_wire_v2", "sticky_motion_guard_reuse", "sticky_motion_guarded_route_hint",
               "sticky_motion_tick_velocity", "sticky_motion_guard_reuse_rebase", "sticky_motion_large_page_guard_batch",
               "durable_sparse_projection", "sticky_motion_wide_pages", "sticky_motion_scalar_cold_inventory",
               "sticky_motion_roster_stamp", "sticky_motion_roster_watch_floor", "sticky_motion_sharded_cold_roster",
               "sticky_motion_compact_velocity_receipts", "sticky_motion_lossless_pages",
               "sticky_motion_ack_roster_stamp", "sticky_motion_cold_velocity_batch", "sticky_motion_cold_guard_rebase",
               "sticky_motion_guarded_stop_batch", "sticky_motion_guarded_overlay_prune",
               "sticky_motion_guarded_velocity_precheck", "sticky_motion_guarded_velocity_plan_reuse",
               "event_work_marker_delta",
               "event_timer_work_cache", "event_settled_work_cache", "event_work_marker_watch",
               "event_anchored_plans", "event_deadline_work_index", "durable_event_timer_transfer",
               "durable_event_timer_activation")
    expected.update((key, True) for key in options if "--" + key.replace("_", "-") in argv)
    issues.extend(f"{key} differs from planned offer" for key, value in expected.items() if run.get(key) != value)
    start, end = (run.get(f"workload_{part}_unix_ns") for part in ("started", "ended"))
    has_window = type(start) is int and type(end) is int and 0 < start < end
    if run.get("bot_process_timed_out"):
        issues.append("Bot exceeded the process time budget")
    if not has_window or end - start != duration or run["workload"]["elapsed_ns"] != duration:
        issues.append("workload window differs from planned duration")
    operations = run["workload"]["operations"]
    attempts = {key: row["attempts"] for key, row in operations.items()}
    expected_ops = {"input": rounds * movers, "observe": rounds * observers, "profile_tick": rounds,
                    "observation_frame": rounds}
    if profile == "slg":
        expected_ops = {"arrival_poll": rounds * movers, "camera_snapshot": rounds}
        for level in range(3):
            expected_ops[f"camera_lod{level}"] = sum(len(range((level - step) % 3, observers, 3))
                                                     for step in range(rounds))
        launches = attempts.get("march", 0)
        if not (movers <= launches <= movers * rounds and 0 <= run["marches_pending"] <= movers and
                0 < run["arrivals"] <= expected_ops["arrival_poll"] and
                run["arrivals"] + run["marches_pending"] == launches):
            issues.append("march launches do not reconcile with arrivals and pending troops")
        expected_ops["march"] = launches
    if attempts != expected_ops:
        issues.append("operation counts differ from complete fixed-offer rounds")
    if (sum(attempts.values()) != run["workload"]["attempts"] or
            sum(row["errors"] for row in operations.values()) or run["workload"]["errors"] or run["setup"]["errors"]):
        issues.append("unexpected application or setup errors")
    cadence = verify.read(case / "worker-cadence.json")
    if Decimal(cadence["gate"]["min_success_hz"]) != minimum:
        issues.append("recorded Worker threshold differs from planned threshold")
    stats, sample_error = {}, None
    if has_window:
        try:
            stats = verify.worker_samples(case, start, end, cadence, workers, verify_handoffs=(profile == "mmo"))
        except (ArithmeticError, KeyError, OSError, TypeError, ValueError) as error:
            sample_error = str(error)
            issues.append(f"invalid Worker evidence: {error}")
    for worker, sample in stats.items():
        del sample["samples"]
        if sample["coverage"] < Decimal("0.8") or sample["success_hz"] < minimum or sample["failures"]:
            issues.append(f"{worker} failed the local cadence gate")
        if "--worker-tick-catchup" in argv and "worker_tick_catchup" not in sample:
            issues.append(f"{worker} missing retained and skipped Tick counters")
    if cadence["gate"]["failures"] or exit_code:
        issues.append("capacity driver reported a failed gate or a nonzero exit")
    hashes = {}
    evidence = [operations_path, schedule_path, case / "worker-ticks.jsonl",
                output / "command.json", output / "storage-layout.json"]
    if arm.get("compaction_tuning"):
        evidence.append(layout_path)
        evidence.extend(case / f"etcd-{member['name']}.log" for member in layout["configured_members"])
    if has_window:
        evidence.append(case / "resource-samples.jsonl")
    gauges = {"--worker-tick-catchup": ("dwe_world_tick_catchup_max_retained", 2),
              "--sticky-motion-wide-pages": ("dwe_world_motion_page_width", 512),
              "--etcd-leader-write-preference": ("dwe_world_etcd_leader_write_preference_enabled", 1),
              "--sticky-motion-roster-stamp": ("dwe_world_work_roster_stamp_enabled", 1),
              "--sticky-motion-compact-velocity-receipts": ("dwe_world_motion_compact_velocity_receipts_enabled", 1),
              "--sticky-motion-lossless-pages": ("dwe_world_motion_lossless_pages_enabled", 1),
              "--sticky-motion-ack-roster-stamp": ("dwe_world_work_roster_ack_enabled", 1),
              "--sticky-motion-sharded-cold-roster": ("dwe_world_work_roster_cold_shards_enabled", 1),
              "--sticky-motion-cold-guard-rebase": ("dwe_world_motion_cold_guard_rebase_enabled", 1),
              "--sticky-motion-roster-watch-floor": ("dwe_world_work_roster_watch_floor_enabled", 1),
              "--sticky-motion-guarded-stop-batch":
                  ('dwe_world_motion_page_guard_opt_enabled{optimization="stop_batch"}', 1),
              "--sticky-motion-guarded-overlay-prune":
                  ('dwe_world_motion_page_guard_opt_enabled{optimization="overlay_prune"}', 1),
              "--sticky-motion-guarded-velocity-precheck":
                  ('dwe_world_motion_page_guard_opt_enabled{optimization="velocity_precheck"}', 1),
              "--sticky-motion-guarded-velocity-plan-reuse":
                  ('dwe_world_motion_page_guard_opt_enabled{optimization="velocity_plan_reuse"}', 1)}
    runtime_checks = [gauge for flag, gauge in gauges.items() if flag in argv]
    if "--sticky-motion-tick-velocity-limit" in argv:
        runtime_checks.append(("dwe_world_motion_tick_velocity_limit", chosen("--sticky-motion-tick-velocity-limit")))
    if runtime_checks:
        for worker in range(workers):
            for phase in ("before", "after"):
                path = case / f"worker-{worker}-{phase}.prom"
                for metric, expected_value in runtime_checks:
                    if exact_gauge(path, metric) != expected_value:
                        issues.append(f"Worker {worker} did not expose {metric}={expected_value} {phase} the run")
                evidence.append(path)
    if btrfs_nocow:
        evidence.append(case / NOCOW_AFTER)
    for path in evidence:
        with path.open("rb") as source:
            hashes[path.name] = file_digest(source, "sha256").hexdigest()
    result = {"passed": not issues, "issues": issues, "command_exit": exit_code,
            "minimum_worker_success_hz": minimum,
            "slowest_worker_hz": min((sample["success_hz"] for sample in stats.values()), default=None),
            "worker_sample_error": sample_error, "workers": stats, "schedule": computed, "operations": operations,
            "runtime": run.get("runtime"), "http": run.get("http"), "arrivals": run.get("arrivals"),
            "entities_spawned": run.get("entities_spawned"), "workload_started": has_window,
            "marches_pending": run.get("marches_pending"), "setup": run["setup"],
            "voters": membership, "mounts": mounts, "sha256": hashes}
    if io_interval:
        result["linux_io"] = verify_linux_io(case, start if has_window else None, end if has_window else None, io_interval)
    return result


def check_compaction_sleep_control(plan, build, control, verify):
    plan_path, build_path = control / "matrix-plan.json", control / "build.json"
    control_plan, control_build = verify.read(plan_path), verify.read(build_path)
    verify.verify_build(control, control_build, False)
    check_capacity_overlay(control, control_plan, control_build)
    overlay_key = "capacity_tool_overlay"

    def without_tool_overlay(value):
        return {key: data for key, data in value.items() if key != overlay_key}

    if without_tool_overlay(build) != without_tool_overlay(control_build):
        raise ValueError("sleep treatment and control do not use the same runtime build")
    control_overlay = control_plan.get(overlay_key)
    if control_overlay is None:
        control_source = sha256(control / "fixture" / CAPACITY_TOOL)
    else:
        control_source = control_overlay["source_sha256"]
    if plan.get(overlay_key, {}).get("source_sha256") != control_source:
        raise ValueError("sleep treatment and control do not use the same staged source")

    control_arms = {}
    for name, arm in plan["arms"].items():
        tuning = arm.get("compaction_tuning", {}).copy()
        sleep = tuning.pop("sleep_ms", None)
        if sleep is None:
            raise ValueError(f"{name}: sleep treatment must explicitly set the sleep interval")
        options = etcd_compaction.capacity_args(etcd_compaction.tuning(sleep_ms=sleep))
        if arm["argv"][-len(options):] != options:
            raise ValueError(f"{name}: sleep treatment differs from the declared sleep interval")
        unchanged = {key: data for key, data in arm.items() if key != "compaction_tuning"}
        unchanged["argv"] = arm["argv"][:-len(options)]
        if tuning:
            unchanged["compaction_tuning"] = tuning
        control_arms[name] = unchanged
    if {**without_tool_overlay(plan), "arms": control_arms} != without_tool_overlay(control_plan):
        raise ValueError("sleep treatment changes settings besides the sleep interval")
    return {"matrix_plan_sha256": sha256(plan_path), "build_manifest_sha256": sha256(build_path)}


def verify_matrix(root, sleep_control=None):
    import verify_wal_media as verify
    import workload_schedule as schedules

    build = verify.read(root / "build.json")
    binary_names = verify.verify_build(root, build, False)
    plan = verify.read(root / "matrix-plan.json")
    if plan.get("fixture") not in (ORDINARY_FIXTURE, BTRFS_NOCOW_FIXTURE):
        raise ValueError("unsupported matrix storage fixture")
    btrfs_nocow = plan["fixture"] == BTRFS_NOCOW_FIXTURE
    if not plan["arms"]:
        raise ValueError("matrix evidence has no declared arms")
    check_capacity_overlay(root, plan, build)
    comparable = {}
    for name, arm in plan["arms"].items():
        argv = arm["argv"].copy()
        argv[argv.index("--workers") + 1] = "<worker-count>"
        key = arm["profile"], arm["tick_hz"]
        if comparable.setdefault(key, argv) != argv:
            raise ValueError(f"{name} differs from the other offers at this profile and Tick rate")
    result = {"build": build, "verified_binaries": binary_names, "plan": plan, "trials": {}}
    if sleep_control is not None:
        result["compaction_sleep_control"] = check_compaction_sleep_control(plan, build, sleep_control, verify)
    for name, arm in plan["arms"].items():
        try:
            result["trials"][name] = verify_arm(root, name, arm, build, verify, schedules, btrfs_nocow=btrfs_nocow)
        except (ArithmeticError, KeyError, OSError, TypeError, ValueError) as error:
            result["trials"][name] = {"passed": False, "issues": [str(error)]}
    write_json(root / "matrix-verified.json", result)
    for name, trial in result["trials"].items():
        verdict = "passed" if trial["passed"] else "failed"
        print(f"{name}: {verdict} {{slowest_hz={trial.get('slowest_worker_hz')}, issues={trial['issues']}}}")
    return int(not all(trial["passed"] for trial in result["trials"].values()))


def offer_arguments(parser):
    parser.add_argument("--source", type=Path, required=True, help="clean checkout with capacity and WAL tools")
    parser.add_argument("--workers", choices=WORKERS, nargs="+", type=int, default=list(WORKERS))
    parser.add_argument("--tick-hz", choices=TICK_RATES, nargs="+", type=int, default=[20])
    parser.add_argument("--profiles", choices=PROFILES, nargs="+", default=list(PROFILES))
    parser.add_argument("--btrfs-nocow", action="store_true",
                        help="apply NOCOW on both fresh Btrfs volumes and verify the actual etcd files")
    etcd_compaction.add_arguments(parser)
    linux_io.add_argument(parser)
    parser.add_argument("--mmo-worker-tick-catchup", action="store_true")
    parser.add_argument("--mmo-seconds", type=int, default=120, help="positive multiple of 5 (default 120)")
    parser.add_argument("--slg-seconds", type=int, default=180, help="positive multiple of 60 (default 180)")
    parser.add_argument("--mmo-entities", type=int, default=5000)
    parser.add_argument("--mmo-movers", type=int, default=256)
    parser.add_argument("--mmo-observers", type=int, default=256)
    parser.add_argument("--mmo-parallelism", type=int, default=16)
    parser.add_argument("--mmo-motion-storage", choices=("canonical", "guarded-v2"), default="canonical")
    parser.add_argument("--mmo-marker-watch", action="store_true")
    parser.add_argument("--mmo-leader-write", action="store_true")
    parser.add_argument("--mmo-large-page-guard-batch", action="store_true")
    parser.add_argument("--mmo-sparse-projection", action="store_true")
    parser.add_argument("--mmo-wide-pages", action="store_true")
    parser.add_argument("--mmo-roster-stamp", action="store_true")
    parser.add_argument("--mmo-compact-velocity-receipts", action="store_true")
    parser.add_argument("--mmo-lossless-motion-pages", action="store_true")
    parser.add_argument("--mmo-roster-watch-floor", action="store_true")
    parser.add_argument("--mmo-ack-roster-stamp", action="store_true")
    parser.add_argument("--mmo-sharded-cold-roster", action="store_true")
    parser.add_argument("--mmo-guarded-stop-batch", action="store_true")
    parser.add_argument("--mmo-guarded-overlay-prune", action="store_true")
    parser.add_argument("--mmo-tick-velocity-limit", type=int, choices=(0, 24, 28), default=0)
    parser.add_argument("--mmo-guarded-velocity-precheck", action="store_true")
    parser.add_argument("--mmo-guarded-velocity-plan-reuse", action="store_true")
    parser.add_argument("--mmo-cold-velocity-batch", action="store_true")
    parser.add_argument("--mmo-cold-guard-rebase", action="store_true")
    parser.add_argument("--mmo-scalar-cold-inventory", action="store_true")
    parser.add_argument("--mmo-work-cache-rows", type=int, default=0,
                        help="runtime work cache row bound, 0 uses the existing default")
    parser.add_argument("--mmo-setup-budget-seconds", type=int, default=180,
                        help="Bot setup and teardown time beyond its fixed offer window")
    parser.add_argument("--mmo-distribution", choices=("uniform", "walk", "cross-all", "hotspot"), default="cross-all")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    offer_arguments(commands.add_parser("plan", help="print exact offers without touching Docker"))
    runner = commands.add_parser("run", help="stage once and run arms in order")
    offer_arguments(runner)
    runner.add_argument("--etcd", type=Path, required=True, help="Linux etcd matching the Docker server architecture")
    runner.add_argument("--output", type=Path, required=True, help="new matrix evidence directory")
    verifier = commands.add_parser("verify", help="recompute gates from preserved reports and raw counters")
    verifier.add_argument("root", type=Path)
    verifier.add_argument("--compaction-sleep-control", type=Path,
                          help="verify the same-build matrix plan without the sleep override")
    args = parser.parse_args()
    if args.action == "verify":
        root = args.root.resolve(strict=True)
        sys.path.insert(0, str(root / "fixture/tools"))
        control = args.compaction_sleep_control
        return verify_matrix(root, control.resolve(strict=True) if control is not None else None)

    if any(len(values) != len(set(values)) for values in (args.workers, args.tick_hz, args.profiles)):
        parser.error("duplicate Worker counts, profiles or Tick targets")
    if args.mmo_seconds < 5 or args.mmo_seconds % 5 or args.slg_seconds < 60 or args.slg_seconds % 60:
        parser.error("durations must contain whole positive workload rounds")
    if not (0 < args.mmo_observers <= args.mmo_entities and 0 < args.mmo_movers <= args.mmo_entities
            and 1 <= args.mmo_parallelism <= 256 and args.mmo_setup_budget_seconds >= 1
            and 0 <= args.mmo_work_cache_rows <= 16_384):
        parser.error("MMO requires valid entity, mover, observer, parallelism and setup counts")
    if args.mmo_large_page_guard_batch and (args.mmo_motion_storage != "guarded-v2" or "mmo" not in args.profiles):
        parser.error("--mmo-large-page-guard-batch requires MMO with guarded-v2 motion storage")
    if args.mmo_worker_tick_catchup and "mmo" not in args.profiles:
        parser.error("--mmo-worker-tick-catchup requires an MMO arm")
    if args.mmo_wide_pages and not args.mmo_large_page_guard_batch:
        parser.error("--mmo-wide-pages requires --mmo-large-page-guard-batch")
    if args.mmo_sparse_projection and "mmo" not in args.profiles:
        parser.error("--mmo-sparse-projection requires an MMO arm")
    if args.mmo_leader_write and "mmo" not in args.profiles:
        parser.error("--mmo-leader-write requires an MMO arm")
    if args.mmo_tick_velocity_limit and not args.mmo_wide_pages:
        parser.error("--mmo-tick-velocity-limit requires --mmo-wide-pages")
    if (args.mmo_guarded_stop_batch or args.mmo_guarded_velocity_precheck) and not args.mmo_large_page_guard_batch:
        parser.error("guarded stops and velocity precheck require --mmo-large-page-guard-batch")
    if args.mmo_guarded_overlay_prune and (args.mmo_motion_storage != "guarded-v2" or "mmo" not in args.profiles):
        parser.error("--mmo-guarded-overlay-prune requires MMO with guarded-v2 motion storage")
    if args.mmo_guarded_velocity_plan_reuse and not args.mmo_guarded_velocity_precheck:
        parser.error("--mmo-guarded-velocity-plan-reuse requires --mmo-guarded-velocity-precheck")
    if args.mmo_cold_velocity_batch and (args.mmo_motion_storage != "guarded-v2" or "mmo" not in args.profiles):
        parser.error("--mmo-cold-velocity-batch requires MMO with guarded-v2 motion storage")
    if args.mmo_cold_guard_rebase and not (args.mmo_cold_velocity_batch and args.mmo_ack_roster_stamp):
        parser.error("--mmo-cold-guard-rebase requires --mmo-cold-velocity-batch and --mmo-ack-roster-stamp")
    if args.mmo_ack_roster_stamp and not args.mmo_roster_stamp:
        parser.error("--mmo-ack-roster-stamp requires --mmo-roster-stamp")
    if args.mmo_sharded_cold_roster and not args.mmo_roster_stamp:
        parser.error("--mmo-sharded-cold-roster requires --mmo-roster-stamp")
    if args.mmo_roster_watch_floor and not (args.mmo_roster_stamp and args.mmo_marker_watch):
        parser.error("--mmo-roster-watch-floor requires --mmo-roster-stamp and --mmo-marker-watch")
    if args.mmo_roster_stamp and not args.mmo_wide_pages:
        parser.error("--mmo-roster-stamp requires --mmo-wide-pages")
    if args.mmo_compact_velocity_receipts and not args.mmo_roster_stamp:
        parser.error("--mmo-compact-velocity-receipts requires --mmo-roster-stamp")
    if args.mmo_lossless_motion_pages and not args.mmo_compact_velocity_receipts:
        parser.error("--mmo-lossless-motion-pages requires --mmo-compact-velocity-receipts")
    if args.mmo_scalar_cold_inventory and (args.mmo_motion_storage != "guarded-v2" or "mmo" not in args.profiles):
        parser.error("--mmo-scalar-cold-inventory requires MMO with guarded-v2 motion storage")
    source = args.source.resolve(strict=True)
    sys.path.insert(0, str(source / "tools"))
    import wal_media_experiment as wal

    try:
        plan = make_plan(args, wal)
        plan_capacity_overlay(plan, source)
    except ValueError as err:
        parser.error(str(err))
    if args.action == "plan":
        print(json.dumps(plan, indent=2))
        return 0
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    write_json(root / "matrix-plan.json", plan)
    fixture = wal.stage_fixture(source, root, args.etcd.resolve(strict=True))
    stage_capacity_overlay(root, fixture, plan)
    for name, arm in plan["arms"].items():
        output = root / name
        try:
            run_arm(wal, fixture, output, arm["argv"], btrfs_nocow=args.btrfs_nocow)
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
            write_json(output / "run-error.json", {"message": str(error)})
            print(f"{name}: {error}", file=sys.stderr, flush=True)
    return verify_matrix(root)


if __name__ == "__main__":
    raise SystemExit(main())
