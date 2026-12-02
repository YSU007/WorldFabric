#!/usr/bin/env python3
"""Run isolated Linux capacity fixtures on ordinary or in-memory WAL mounts."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import uuid

import etcd_compaction
import linux_io
from motion_policy import TICK_VELOCITY_WAIT_FLAG, add_tick_velocity_wait_argument, tick_velocity_max_wait_ns


PYTHON = "python@sha256:9ef1a599f863231c3d91e941389bfdc4a2d6070557243d54df1a4e57015b960e"
ETCD = "quay.io/coreos/etcd:v3.7.1@sha256:3c66a5191d37a11af19f50ad49beed162a988bd1752eabc9fe6b164f7ee443e5"
WAL = "/bench-wal"
BACKEND = "/bench-data"
BTRFS_NOCOW_TREATMENT = "disk-btrfs-nocow"
WAL_BYTES = 2 * 1024**3
SLG_SIZES = {"intermediate": (10_000, 1_000, 600), "standard": (100_000, 10_000, 3600)}
SLG_CAMERAS = 5_000
SLG_WORKERS = 8
MAX_SLG_WORK_CACHE_ROWS = 16_384
SLG_DURATION = 180
SLG_ROUND_INTERVAL = 60
MMO_DURATION = 120
MMO_SETUP_BUDGET = 120
MAX_MMO_SETUP_BUDGET = 600
MMO_ROUND_INTERVAL = 5
MAX_MMO_DURATION = 1800

GO_WRAPPER = """#!/usr/bin/env python3
import pathlib
import shutil
import sys

args = sys.argv[1:]
if len(args) != 5 or args[:3] != ["build", "-trimpath", "-o"] or args[4] not in ("./cmd/worldd", "./cmd/bot"):
    sys.exit("unexpected compiler command in prebuilt capacity fixture")
shutil.copy2(pathlib.Path("/fixture/bin") / pathlib.Path(args[4]).name, args[3])
"""

MOUNTS = """import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile


def attributes(path):
    result = subprocess.check_output(["lsattr", "-d", str(path)], text=True)
    flags = result.split(maxsplit=1)[0]
    if "C" not in flags:
        sys.exit(f"NOCOW flag was not inherited on {path}")
    return flags


def prepare_nocow(path):
    subprocess.run(["chattr", "+C", path], check=True)
    root = attributes(path)
    with tempfile.TemporaryDirectory(dir=path, prefix=".dwe-nocow-") as directory:
        child = attributes(directory)
        probe = Path(directory) / "probe"
        probe.write_bytes(b"WorldFabric NOCOW inheritance probe")
        return {"root_flags": root, "child_flags": child, "file_flags": attributes(probe)}


wal, data = "/bench-wal", "/bench-data"
treatment = sys.argv[1]
table = {}
for line in Path("/proc/self/mountinfo").read_text().splitlines():
    left, right = line.split(" - ", 1)
    target = left.split()[4]
    if target in (wal, data):
        table[target] = right.split()[0]
if (treatment not in ("memory", "disk", "disk-btrfs-nocow") or len(table) != 2 or
        table[data] == "tmpfs" or (table[wal] == "tmpfs") != (treatment == "memory")):
    sys.exit("unexpected benchmark mount layout")
out = {"wal_mount": wal, "backend_mount": data, "wal_fs": table[wal], "backend_fs": table[data],
       "wal_bytes": os.statvfs(wal).f_frsize * os.statvfs(wal).f_blocks,
       "backend_bytes": os.statvfs(data).f_frsize * os.statvfs(data).f_blocks,
       "kernel": platform.release(), "system": platform.system(), "machine": platform.machine(),
       "python_version": platform.python_version(), "gomaxprocs": os.environ["GOMAXPROCS"],
       "etcd_version": subprocess.check_output(["/fixture/bin/etcd", "--version"], text=True).strip()}
if treatment == "disk-btrfs-nocow":
    if any(filesystem != "btrfs" for filesystem in table.values()):
        sys.exit("NOCOW requires Btrfs WAL and backend volumes")
    if any(next(Path(path).iterdir(), None) is not None for path in table):
        sys.exit("NOCOW requires empty isolated volumes")
    out["btrfs_nocow"] = {"wal": prepare_nocow(wal), "backend": prepare_nocow(data)}
Path("/evidence/storage-layout.json").write_text(json.dumps(out, indent=2) + "\\n")
"""

ENTRYPOINT = """python3 -B /fixture/mounts.py "$1"
shift
exec python3 -B /fixture/tools/capacity.py "$@"
"""


def check(command, **kwargs):
    return subprocess.check_output(command, text=True, **kwargs).strip()


def docker_build_target(info):
    fields = info.split(maxsplit=3)
    go_architectures = {"aarch64": "arm64", "arm64": "arm64", "x86_64": "amd64", "amd64": "amd64"}
    if len(fields) < 3 or fields[1] != "linux" or fields[2] not in go_architectures:
        raise ValueError("capacity fixtures require a Linux arm64 or amd64 Docker daemon")
    return go_architectures[fields[2]]


def stage_fixture(src, root, etcd, *, extra_commands=None, worldd_build_flags=()):
    if check(["git", "status", "--porcelain"], cwd=src):
        raise ValueError("a clean Git checkout is required")
    revision = check(["git", "rev-parse", "HEAD"], cwd=src)
    docker_info = check(["docker", "info", "--format",
                         "{{.ServerVersion}} {{.OSType}} {{.Architecture}} {{.OperatingSystem}} {{.KernelVersion}} {{.NCPU}} {{.MemTotal}}"],
                        timeout=20)
    target = docker_build_target(docker_info)
    fixture = root / "fixture"
    binary = fixture / "bin"
    binary.mkdir(parents=True)
    shutil.copytree(src / "tools", fixture / "tools", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(etcd, binary / "etcd")
    (fixture / "mounts.py").write_text(MOUNTS)
    wrapper = binary / "go"
    wrapper.write_text(GO_WRAPPER)
    wrapper.chmod(0o700)
    build_env = {"CGO_ENABLED": "0", "GOOS": "linux", "GOARCH": target,
                 "GOMAXPROCS": "4", "GOTOOLCHAIN": "local"}
    env = dict(os.environ, **build_env)
    commands = {"worldd": "./cmd/worldd", "bot": "./cmd/bot"}
    if extra_commands:
        commands.update(extra_commands)
    builds = [["go", "build", "-trimpath", *(worldd_build_flags if name == "worldd" else ()), "-o", str(binary / name), package]
              for name, package in commands.items()]
    for argv in builds:
        subprocess.run(argv, cwd=src, env=env, check=True, timeout=90)
    digests = {}
    for command in (*commands, "etcd"):
        with (binary / command).open("rb") as stream:
            digests[command] = hashlib.file_digest(stream, "sha256").hexdigest()
    image_ids = {name: check(["docker", "image", "inspect", "--format", "{{.Id}}", image], timeout=15)
                 for name, image in (("python", PYTHON), ("etcd", ETCD))}
    metadata = {"commit": revision, "sha256": digests, "gomaxprocs": 4, "fixture_goarch": target,
                "versions": {"go": check(["go", "version"], cwd=src), "docker": docker_info},
                "images": {"python": PYTHON, "etcd": ETCD, "ids": image_ids}}
    if extra_commands:
        if (check(["git", "rev-parse", "HEAD"], cwd=src) != revision
                or check(["git", "status", "--porcelain"], cwd=src)):
            raise ValueError("the Git checkout changed while staging the fixture")
        metadata["build"] = {"cwd": str(src), "env_overrides": build_env, "commands": builds}
    (root / "build.json").write_text(json.dumps(metadata, indent=2) + "\n")
    return fixture


def slg_capacity_args(size, work_cache_rows=0, event_work_marker_delta=False, troop_parallelism=0,
                      event_work_marker_departures=False, *, event_timer_work_cache=False, event_settled_work_cache=False,
                      durable_event_timer_transfer=False, event_work_marker_watch=False, event_anchored_plans=False,
                      event_deadline_work_index=False,
                      durable_event_timer_activation=False, durable_sticky_ownership=False,
                      durable_event_timer_target_finalize=False, worker_tick_catchup=False, event_deadline_paged_projection=False,
                      durable_event_timer_topology_hint=False,
                      replica_spatial_index=False, slg_chunk_coverage=False, slg_focused_cameras=False,
                      etcd_leader_read_preference=False, etcd_leader_write_preference=False):
    if etcd_leader_write_preference and not etcd_leader_read_preference:
        raise ValueError("--etcd-leader-write-preference requires --etcd-leader-read-preference")
    if worker_tick_catchup and not event_deadline_work_index:
        raise ValueError("--worker-tick-catchup requires --event-deadline-work-index")
    if durable_event_timer_target_finalize and (not durable_event_timer_transfer or
                                               not event_deadline_work_index or durable_sticky_ownership):
        raise ValueError("--durable-event-timer-target-finalize requires --durable-event-timer-transfer and --event-deadline-work-index with spatially coupled ownership")
    if durable_event_timer_topology_hint and not durable_event_timer_target_finalize:
        raise ValueError("--durable-event-timer-topology-hint requires --durable-event-timer-target-finalize")
    if durable_event_timer_activation and not durable_event_timer_transfer:
        raise ValueError("--durable-event-timer-activation requires --durable-event-timer-transfer")
    if event_work_marker_watch and not event_work_marker_delta:
        raise ValueError("--event-work-marker-watch requires --event-work-marker-delta")
    if event_timer_work_cache and not event_work_marker_delta:
        raise ValueError("--event-timer-work-cache requires --event-work-marker-delta")
    if event_settled_work_cache and not event_timer_work_cache:
        raise ValueError("--event-settled-work-cache requires --event-timer-work-cache")
    if event_deadline_work_index and (not event_settled_work_cache or not event_work_marker_delta):
        raise ValueError("--event-deadline-work-index requires --event-settled-work-cache and --event-work-marker-delta")
    if event_deadline_paged_projection and not event_deadline_work_index:
        raise ValueError("--event-deadline-paged-projection requires --event-deadline-work-index")
    static, troops, timeout = SLG_SIZES[size]
    args = [
        "--output", "/evidence/capacity", "--scenarios", "slg", "--workers", str(SLG_WORKERS),
        "--etcd-members", "3", "--etcd-wal-root", WAL, "--entities", str(static + troops),
        "--observers", str(SLG_CAMERAS), "--movers", str(troops), "--duration", f"{SLG_DURATION}s",
        "--round-interval", f"{SLG_ROUND_INTERVAL}s", "--max-bot-start-lag-ms", "250",
        "--batch-aoi", "--revisioned-work-index", "--fused-work-tick-read", "--durable-tick-parallelism", "8",
        "--world-size", "4096", "--chunk-size", "16", "--tick-hz", "20", "--tick-sample-ms", "250",
        "--min-worker-tick-hz", "18", "--seed", "42", "--timeout", str(timeout), "--slg-distribution", "zoom",
        "--etcd-sample-ms", "2000", "--process-sample-ms", "2000",
    ]
    if work_cache_rows:
        args.extend(("--work-cache-rows", str(work_cache_rows)))
    if event_work_marker_delta:
        args.append("--event-work-marker-delta")
    if troop_parallelism:
        args.extend(("--slg-troop-parallelism", str(troop_parallelism)))
    if event_work_marker_departures:
        args.append("--event-work-marker-departures")
    if event_timer_work_cache:
        args.append("--event-timer-work-cache")
    if event_settled_work_cache:
        args.append("--event-settled-work-cache")
    if durable_event_timer_transfer:
        args.append("--durable-event-timer-transfer")
    if durable_event_timer_activation:
        args.append("--durable-event-timer-activation")
    if event_work_marker_watch:
        args.append("--event-work-marker-watch")
    if event_anchored_plans:
        args.append("--event-anchored-plans")
    if event_deadline_work_index:
        args.append("--event-deadline-work-index")
    if worker_tick_catchup:
        args.append("--worker-tick-catchup")
    if durable_event_timer_target_finalize:
        args.append("--durable-event-timer-target-finalize")
    if durable_sticky_ownership:
        args.append("--durable-sticky-ownership")
    if event_deadline_paged_projection:
        args.append("--event-deadline-paged-projection")
    if replica_spatial_index:
        args.append("--replica-spatial-index")
    if slg_chunk_coverage:
        args.append("--slg-chunk-coverage")
    if slg_focused_cameras:
        args.append("--slg-focused-cameras")
    if durable_event_timer_topology_hint:
        args.append("--durable-event-timer-topology-hint")
    if etcd_leader_read_preference:
        args.append("--etcd-leader-read-preference")
    if etcd_leader_write_preference:
        args.append("--etcd-leader-write-preference")
    return args


def mmo_duration_seconds(mode, requested):
    if requested is None:
        return MMO_DURATION
    if mode != "durable-cross-10k":
        raise ValueError("--mmo-duration-seconds requires --mode durable-cross-10k")
    if type(requested) is not int or not MMO_DURATION <= requested <= MAX_MMO_DURATION or requested % MMO_ROUND_INTERVAL:
        raise ValueError(f"--mmo-duration-seconds requires a multiple of {MMO_ROUND_INTERVAL} from {MMO_DURATION} to {MAX_MMO_DURATION}")
    return requested


def mmo_setup_budget_seconds(mode, requested):
    if requested is None:
        return MMO_SETUP_BUDGET
    if mode != "durable-cross-10k":
        raise ValueError("--mmo-setup-budget-seconds requires --mode durable-cross-10k")
    if type(requested) is not int or not MMO_SETUP_BUDGET <= requested <= MAX_MMO_SETUP_BUDGET:
        raise ValueError(f"--mmo-setup-budget-seconds must be from {MMO_SETUP_BUDGET} to {MAX_MMO_SETUP_BUDGET}")
    return requested


def validate_mmo_motion_pages(mode, *, sticky, compare, pages, marker_delta=False, marker_prefetch=False,
                              motion_ack_velocity=False, base_hints=False, compact_fusion=False, prelock_read=False,
                              page_guards=False, guard_reuse=False, tick_velocity=False, guarded_route_hint=False,
                              tick_velocity_max_wait_ms=0, guard_reuse_rebase=False, page_wire_v2=False):
    if page_wire_v2 and not page_guards:
        raise ValueError("--sticky-motion-page-wire-v2 requires --sticky-motion-page-guards")
    if guard_reuse_rebase and not (guard_reuse and tick_velocity):
        raise ValueError("--sticky-motion-guard-reuse-rebase requires "
                         "--sticky-motion-guard-reuse and --sticky-motion-tick-velocity")
    tick_velocity_max_wait_ns(tick_velocity, tick_velocity_max_wait_ms)
    if guarded_route_hint and not page_guards:
        raise ValueError("--sticky-motion-guarded-route-hint requires --sticky-motion-page-guards")
    if guard_reuse and not (page_guards and base_hints):
        raise ValueError("--sticky-motion-guard-reuse requires --sticky-motion-page-guards and --sticky-motion-base-hints")
    if tick_velocity and not page_guards:
        raise ValueError("--sticky-motion-tick-velocity requires --sticky-motion-page-guards")
    if compact_fusion and not base_hints:
        raise ValueError("--sticky-motion-compact-read-fusion requires --sticky-motion-base-hints")
    if prelock_read and not (pages and marker_delta):
        raise ValueError("--sticky-motion-prelock-read requires --sticky-motion-pages and --sticky-motion-marker-delta")
    if base_hints and not (pages and marker_delta):
        raise ValueError("--sticky-motion-base-hints requires --sticky-motion-pages and --sticky-motion-marker-delta")
    if page_guards:
        if not (pages and marker_delta):
            raise ValueError("--sticky-motion-page-guards requires --sticky-motion-pages and --sticky-motion-marker-delta")
        if compact_fusion or prelock_read:
            raise ValueError("--sticky-motion-page-guards is incompatible with "
                             "--sticky-motion-compact-read-fusion or --sticky-motion-prelock-read")
    if pages and not compare:
        raise ValueError("--sticky-motion-pages requires --compare-motion-pages")
    if not compare:
        return
    if mode != "durable-cross-10k" or not sticky:
        raise ValueError("--compare-motion-pages requires --mode durable-cross-10k and --durable-sticky-ownership")
    for enabled, flag in ((marker_delta and not pages, "--sticky-motion-marker-delta"),
                          (marker_prefetch, "--sticky-motion-marker-prefetch"),
                          (motion_ack_velocity and not pages, "--durable-motion-ack-velocity")):
        if enabled:
            raise ValueError(f"--compare-motion-pages is incompatible with {flag}")


def mmo_compaction_tuning(mode, batch_limit, sleep_ms):
    values = etcd_compaction.tuning(batch_limit, sleep_ms)
    if values and mode != "durable-cross-10k":
        raise ValueError("etcd compaction tuning requires --mode durable-cross-10k")
    return values


def mmo_capacity_args(mode, *, retention_seconds=None, quota_backend_bytes=None,
                      etcd_leader_read_preference=False, durable_motion_ack_velocity=False,
                      durable_sticky_ownership=False, sticky_motion_marker_delta=False,
                      sticky_motion_marker_prefetch=False, sticky_motion_base_hints=False,
                      sticky_motion_compact_read_fusion=False, sticky_motion_prelock_read=False, sticky_motion_page_guards=False,
                      sticky_motion_page_wire_v2=False, sticky_motion_guard_reuse=False,
                      sticky_motion_guard_reuse_rebase=False, sticky_motion_tick_velocity=False,
                      sticky_motion_guarded_route_hint=False, sticky_motion_tick_velocity_max_wait_ms=0,
                      duration_seconds=None, setup_budget_seconds=None,
                      compare_motion_pages=False, sticky_motion_pages=False, compaction_batch_limit=None,
                      compaction_sleep_ms=None, linux_io_sample_ms=0):
    validate_linux_io_mode(linux_io_sample_ms, mode)
    compaction = mmo_compaction_tuning(mode, compaction_batch_limit, compaction_sleep_ms)
    validate_mmo_motion_pages(mode, sticky=durable_sticky_ownership, compare=compare_motion_pages, pages=sticky_motion_pages,
                              marker_delta=sticky_motion_marker_delta, marker_prefetch=sticky_motion_marker_prefetch,
                              motion_ack_velocity=durable_motion_ack_velocity, base_hints=sticky_motion_base_hints,
                              compact_fusion=sticky_motion_compact_read_fusion, prelock_read=sticky_motion_prelock_read,
                              page_guards=sticky_motion_page_guards, guard_reuse=sticky_motion_guard_reuse,
                              tick_velocity=sticky_motion_tick_velocity, guarded_route_hint=sticky_motion_guarded_route_hint,
                              tick_velocity_max_wait_ms=sticky_motion_tick_velocity_max_wait_ms,
                              guard_reuse_rebase=sticky_motion_guard_reuse_rebase, page_wire_v2=sticky_motion_page_wire_v2)
    duration = mmo_duration_seconds(mode, duration_seconds)
    setup_budget = mmo_setup_budget_seconds(mode, setup_budget_seconds)
    workers, entities, movers, length, rounds, parallelism = (
        ("4", "512", "32", "20s", "2s", "8") if mode == "pilot"
        else ("8", "5000", "256", "60s" if mode == "formal" else "120s", "5s", "16"))
    bot_timeout = 180
    if mode == "durable-cross-10k":
        entities, movers = "10000", "1000"
        length, rounds = f"{duration}s", f"{MMO_ROUND_INTERVAL}s"
        bot_timeout = duration + setup_budget
    distribution = "hotspot" if mode == "durable-hotspot" else "cross-all"
    args = [
        "--output", "/evidence/capacity", "--scenarios", "mmo", "--workers", workers,
        "--etcd-members", "3", "--etcd-wal-root", WAL, "--entities", entities,
        "--observers", movers, "--movers", movers, "--duration", length, "--round-interval", rounds,
        "--max-bot-start-lag-ms", "250", "--batch-aoi", "--revisioned-work-index",
        "--fused-work-tick-read", "--revision-hinted-work-tick-read", "--durable-tick-parallelism", "8",
        "--world-size", "4096", "--chunk-size", "16", "--tick-hz", "20", "--tick-sample-ms", "250",
        "--min-worker-tick-hz", "18", "--seed", "42", "--timeout", str(bot_timeout),
        "--mmo-distribution", distribution, "--parallelism", parallelism, "--aoi-limit", "512",
        "--durable-handoff-batch", "--durable-target-commit", "--durable-motion-batch-size", "94",
        "--etcd-sample-ms", "2000",
    ]
    if compare_motion_pages:
        shortcuts = {"--fused-work-tick-read", "--revision-hinted-work-tick-read",
                     "--durable-handoff-batch", "--durable-target-commit"}
        args = [option for option in args if option not in shortcuts]
    if retention_seconds is not None:
        args.extend(("--etcd-retention-seconds", str(retention_seconds)))
    if quota_backend_bytes is not None:
        args.extend(("--etcd-quota-backend-bytes", str(quota_backend_bytes)))
    args.extend(etcd_compaction.capacity_args(compaction))
    if etcd_leader_read_preference:
        args.append("--etcd-leader-read-preference")
    if durable_motion_ack_velocity:
        args.append("--durable-motion-ack-velocity")
    if durable_sticky_ownership:
        args.append("--durable-sticky-ownership")
    if sticky_motion_marker_delta:
        args.append("--sticky-motion-marker-delta")
    if sticky_motion_marker_prefetch:
        args.append("--sticky-motion-marker-prefetch")
    if compare_motion_pages:
        args.append("--compare-motion-pages")
    if sticky_motion_pages:
        args.append("--sticky-motion-pages")
    if sticky_motion_base_hints:
        args.append("--sticky-motion-base-hints")
    if sticky_motion_compact_read_fusion:
        args.append("--sticky-motion-compact-read-fusion")
    if sticky_motion_prelock_read:
        args.append("--sticky-motion-prelock-read")
    if sticky_motion_page_guards:
        args.append("--sticky-motion-page-guards")
    if sticky_motion_page_wire_v2:
        args.append("--sticky-motion-page-wire-v2")
    if sticky_motion_guard_reuse:
        args.append("--sticky-motion-guard-reuse")
    if sticky_motion_guard_reuse_rebase:
        args.append("--sticky-motion-guard-reuse-rebase")
    if sticky_motion_tick_velocity:
        args.append("--sticky-motion-tick-velocity")
    if sticky_motion_guarded_route_hint:
        args.append("--sticky-motion-guarded-route-hint")
    if sticky_motion_tick_velocity_max_wait_ms:
        args.extend((TICK_VELOCITY_WAIT_FLAG, str(sticky_motion_tick_velocity_max_wait_ms)))
    if linux_io_sample_ms:
        args.extend((linux_io.FLAG, str(linux_io_sample_ms)))
    return args


def validate_linux_io_mode(interval, mode):
    linux_io.validate_interval(interval)
    if interval and mode != "durable-cross-10k":
        raise ValueError(f"{linux_io.FLAG} requires the durable-cross-10k WAL fixture")


def validate_btrfs_nocow(enabled, mode, arms):
    if enabled and (mode != "durable-cross-10k" or tuple(arms) != ("A1",)):
        raise ValueError("--btrfs-nocow requires the single A1 durable-cross-10k volume trial")


def run_case(fixture, root, label, mode, *, retention_seconds=None, quota_backend_bytes=None,
             slg_size=None, work_cache_rows=0, event_work_marker_delta=False, troop_parallelism=0,
             replica_spatial_index=False, slg_chunk_coverage=False, slg_focused_cameras=False,
             event_work_marker_departures=False, event_timer_work_cache=False, event_settled_work_cache=False,
             durable_event_timer_transfer=False, event_work_marker_watch=False,
             etcd_leader_read_preference=False, etcd_leader_write_preference=False,
             event_anchored_plans=False, durable_motion_ack_velocity=False, event_deadline_work_index=False,
             durable_event_timer_target_finalize=False, worker_tick_catchup=False, event_deadline_paged_projection=False,
             durable_event_timer_topology_hint=False,
             durable_event_timer_activation=False, durable_sticky_ownership=False, sticky_motion_marker_delta=False,
             sticky_motion_marker_prefetch=False, sticky_motion_base_hints=False,
             sticky_motion_compact_read_fusion=False, sticky_motion_prelock_read=False, sticky_motion_page_guards=False,
             sticky_motion_page_wire_v2=False, sticky_motion_guard_reuse=False,
             sticky_motion_guard_reuse_rebase=False, sticky_motion_tick_velocity=False,
             sticky_motion_guarded_route_hint=False, sticky_motion_tick_velocity_max_wait_ms=0,
             mmo_duration=None, mmo_setup_budget=None,
             compare_motion_pages=False, sticky_motion_pages=False,
             compaction_batch_limit=None, compaction_sleep_ms=None, btrfs_nocow=False, linux_io_sample_ms=0):
    if etcd_leader_write_preference and mode != "durable-slg":
        raise ValueError("--etcd-leader-write-preference requires --mode durable-slg")
    if etcd_leader_write_preference and not etcd_leader_read_preference:
        raise ValueError("--etcd-leader-write-preference requires --etcd-leader-read-preference")
    validate_linux_io_mode(linux_io_sample_ms, mode)
    validate_btrfs_nocow(btrfs_nocow, mode, (label,))
    mmo_compaction_tuning(mode, compaction_batch_limit, compaction_sleep_ms)
    validate_mmo_motion_pages(mode, sticky=durable_sticky_ownership, compare=compare_motion_pages, pages=sticky_motion_pages,
                              marker_delta=sticky_motion_marker_delta, marker_prefetch=sticky_motion_marker_prefetch,
                              motion_ack_velocity=durable_motion_ack_velocity, base_hints=sticky_motion_base_hints,
                              compact_fusion=sticky_motion_compact_read_fusion, prelock_read=sticky_motion_prelock_read,
                              page_guards=sticky_motion_page_guards, guard_reuse=sticky_motion_guard_reuse,
                              tick_velocity=sticky_motion_tick_velocity, guarded_route_hint=sticky_motion_guarded_route_hint,
                              tick_velocity_max_wait_ms=sticky_motion_tick_velocity_max_wait_ms,
                              guard_reuse_rebase=sticky_motion_guard_reuse_rebase, page_wire_v2=sticky_motion_page_wire_v2)
    mmo_duration_seconds(mode, mmo_duration)
    mmo_setup_budget_seconds(mode, mmo_setup_budget)
    for enabled, flag in ((replica_spatial_index, "--replica-spatial-index"),
                          (slg_chunk_coverage, "--slg-chunk-coverage"),
                          (slg_focused_cameras, "--slg-focused-cameras")):
        if enabled and mode != "durable-slg":
            raise ValueError(f"{flag} requires durable-slg")
    if durable_sticky_ownership and mode not in ("durable-slg", "durable-cross-10k"):
        raise ValueError("--durable-sticky-ownership requires durable-slg or durable-cross-10k")
    if sticky_motion_marker_delta and (mode != "durable-cross-10k" or not durable_sticky_ownership):
        raise ValueError("--sticky-motion-marker-delta requires durable-cross-10k and --durable-sticky-ownership")
    if sticky_motion_marker_prefetch and not sticky_motion_marker_delta:
        raise ValueError("--sticky-motion-marker-prefetch requires --sticky-motion-marker-delta")
    if event_deadline_paged_projection and not event_deadline_work_index:
        raise ValueError("--event-deadline-paged-projection requires --event-deadline-work-index")
    if event_timer_work_cache and (mode != "durable-slg" or not event_work_marker_delta):
        raise ValueError("--event-timer-work-cache requires durable-slg and --event-work-marker-delta")
    if event_settled_work_cache and (mode != "durable-slg" or not event_timer_work_cache):
        raise ValueError("--event-settled-work-cache requires durable-slg and --event-timer-work-cache")
    if event_work_marker_watch and (mode != "durable-slg" or not event_work_marker_delta):
        raise ValueError("--event-work-marker-watch requires durable-slg and --event-work-marker-delta")
    if event_deadline_work_index and (mode != "durable-slg" or
                                      not event_settled_work_cache or not event_work_marker_delta):
        raise ValueError("--event-deadline-work-index requires durable-slg, --event-settled-work-cache and --event-work-marker-delta")
    if worker_tick_catchup and (mode != "durable-slg" or not event_deadline_work_index):
        raise ValueError("--worker-tick-catchup requires durable-slg and --event-deadline-work-index")
    if durable_event_timer_target_finalize and (not durable_event_timer_transfer or
                                               not event_deadline_work_index or durable_sticky_ownership):
        raise ValueError("--durable-event-timer-target-finalize requires --durable-event-timer-transfer and --event-deadline-work-index with spatially coupled ownership")
    if durable_event_timer_topology_hint and not durable_event_timer_target_finalize:
        raise ValueError("--durable-event-timer-topology-hint requires --durable-event-timer-target-finalize")
    if durable_event_timer_transfer and mode != "durable-slg":
        raise ValueError("--durable-event-timer-transfer requires durable-slg")
    if durable_event_timer_activation and not durable_event_timer_transfer:
        raise ValueError("--durable-event-timer-activation requires --durable-event-timer-transfer")
    if event_anchored_plans and mode != "durable-slg":
        raise ValueError("--event-anchored-plans requires durable-slg")
    evidence = root / label
    evidence.mkdir(mode=0o700)
    memory = label.startswith("B")
    treatment = BTRFS_NOCOW_TREATMENT if btrfs_nocow else ("memory" if memory else "disk")
    token = "dwe-wal-" + uuid.uuid4().hex
    volumes = [token + "-data"] + ([] if memory else [token + "-wal"])
    allocated = []
    command = [
        "docker", "run", "--rm", "--pull", "never", "--name", token,
        "--network", "none", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--init",
        "--mount", f"type=bind,src={fixture},dst=/fixture,readonly",
        "--mount", f"type=bind,src={evidence},dst=/evidence",
        "--mount", f"type=volume,src={volumes[0]},dst={BACKEND},volume-nocopy",
        "--mount", f"type=tmpfs,dst={WAL},tmpfs-size={WAL_BYTES}" if memory
                   else f"type=volume,src={volumes[1]},dst={WAL},volume-nocopy",
        "-e", f"TMPDIR={BACKEND}", "-e", "GOMAXPROCS=4",
        "-e", "PATH=/fixture/bin:/usr/local/bin:/usr/bin:/bin", "-e", "PYTHONDONTWRITEBYTECODE=1",
        "--entrypoint", "/bin/sh", PYTHON, "-ec", ENTRYPOINT, "capacity", treatment,
    ]
    if mode == "durable-slg":
        scenario, workers = "slg", str(SLG_WORKERS)
        args = slg_capacity_args(slg_size, work_cache_rows, event_work_marker_delta, troop_parallelism,
                                 event_work_marker_departures, event_timer_work_cache=event_timer_work_cache,
                                 event_settled_work_cache=event_settled_work_cache,
                                 durable_event_timer_transfer=durable_event_timer_transfer,
                                 event_work_marker_watch=event_work_marker_watch,
                                 event_anchored_plans=event_anchored_plans,
                                 event_deadline_work_index=event_deadline_work_index,
                                 worker_tick_catchup=worker_tick_catchup,
                                 durable_event_timer_activation=durable_event_timer_activation,
                                 durable_event_timer_target_finalize=durable_event_timer_target_finalize,
                                 durable_event_timer_topology_hint=durable_event_timer_topology_hint,
                                 durable_sticky_ownership=durable_sticky_ownership,
                                 event_deadline_paged_projection=event_deadline_paged_projection,
                                 replica_spatial_index=replica_spatial_index, slg_chunk_coverage=slg_chunk_coverage,
                                 slg_focused_cameras=slg_focused_cameras,
                                 etcd_leader_read_preference=etcd_leader_read_preference,
                                 etcd_leader_write_preference=etcd_leader_write_preference)
        _, _, bot_timeout = SLG_SIZES[slg_size]
        if retention_seconds is not None:
            args.extend(("--etcd-retention-seconds", str(retention_seconds)))
        if quota_backend_bytes is not None:
            args.extend(("--etcd-quota-backend-bytes", str(quota_backend_bytes)))
    else:
        scenario = "mmo"
        args = mmo_capacity_args(mode, retention_seconds=retention_seconds, quota_backend_bytes=quota_backend_bytes,
                                 etcd_leader_read_preference=etcd_leader_read_preference,
                                 durable_motion_ack_velocity=durable_motion_ack_velocity,
                                 durable_sticky_ownership=durable_sticky_ownership,
                                 sticky_motion_marker_delta=sticky_motion_marker_delta,
                                 sticky_motion_marker_prefetch=sticky_motion_marker_prefetch, duration_seconds=mmo_duration,
                                 sticky_motion_base_hints=sticky_motion_base_hints, setup_budget_seconds=mmo_setup_budget,
                                 sticky_motion_compact_read_fusion=sticky_motion_compact_read_fusion,
                                 sticky_motion_prelock_read=sticky_motion_prelock_read,
                                 sticky_motion_page_guards=sticky_motion_page_guards,
                                 sticky_motion_page_wire_v2=sticky_motion_page_wire_v2,
                                 sticky_motion_guard_reuse=sticky_motion_guard_reuse,
                                 sticky_motion_guard_reuse_rebase=sticky_motion_guard_reuse_rebase,
                                 sticky_motion_tick_velocity=sticky_motion_tick_velocity,
                                 sticky_motion_guarded_route_hint=sticky_motion_guarded_route_hint,
                                 sticky_motion_tick_velocity_max_wait_ms=sticky_motion_tick_velocity_max_wait_ms,
                                 compare_motion_pages=compare_motion_pages, sticky_motion_pages=sticky_motion_pages,
                                 compaction_batch_limit=compaction_batch_limit, compaction_sleep_ms=compaction_sleep_ms,
                                 linux_io_sample_ms=linux_io_sample_ms)
        workers = args[args.index("--workers") + 1]
        bot_timeout = int(args[args.index("--timeout") + 1])
    (evidence / "command.json").write_text(json.dumps([*command, *args], indent=2) + "\n")
    try:
        for name in volumes:
            if check(["docker", "volume", "create", "--label", f"dwe.wal-fixture={token}", name], timeout=20) != name:
                raise ValueError("unexpected test volume identity")
            allocated.append(name)
        media = BTRFS_NOCOW_TREATMENT if btrfs_nocow else ("tmpfs" if memory else "volume")
        print(f"{label} started ({media})", flush=True)
        with (evidence / "capacity.log").open("w") as log:
            try:
                result = subprocess.run([*command, *args], stdout=log, stderr=subprocess.STDOUT, timeout=bot_timeout + 80)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                subprocess.run(["docker", "rm", "-f", token], capture_output=True, timeout=20)
                raise
        (evidence / "capacity.exit").write_text(str(result.returncode) + "\n")
        print(f"{label} exited {result.returncode}", flush=True)
        report = evidence / "capacity" / f"{scenario}-{workers}" / "report.json"
        if result.returncode not in (0, 1) or not report.is_file() or not report.stat().st_size:
            raise RuntimeError(f"{label} did not reach the workload window; see {evidence/'capacity.log'}")
    finally:
        if allocated:
            removed = check(["docker", "volume", "rm", *allocated], timeout=20).splitlines()
            if sorted(removed) != sorted(allocated):
                raise RuntimeError("a temporary benchmark volume was not cleaned up")
            (evidence / "volumes-cleaned.txt").write_text("\n".join(removed) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--etcd", type=Path, required=True)
    parser.add_argument("--mode", choices=("pilot", "formal", "durable-cross", "durable-hotspot", "durable-cross-10k",
                                           "durable-slg"),
                        required=True)
    parser.add_argument("--btrfs-nocow", action="store_true",
                        help="test NOCOW on new Btrfs WAL and backend volumes in durable-cross-10k")
    parser.add_argument("--mmo-setup-budget-seconds", type=int,
                        help="Bot time allowance for setup and drain in durable-cross-10k, 120–600 (default 120)")
    parser.add_argument("--mmo-duration-seconds", type=int,
                        help="duration for durable-cross-10k in seconds, 120–1800 in steps of 5 (default 120)")
    parser.add_argument("--slg-size", choices=SLG_SIZES,
                        help="required for durable-slg; 5,000 cameras and 10,000/1,000 or 100,000/10,000 static/troops")
    parser.add_argument("--replica-spatial-index", action="store_true",
                        help="enable indexed replica selection in the durable SLG fixture")
    parser.add_argument("--slg-chunk-coverage", action="store_true",
                        help="send exact chunk coverage masks from SLG camera requests")
    parser.add_argument("--slg-focused-cameras", action="store_true",
                        help="focus SLG camera centers without changing the entity distribution")
    parser.add_argument("--work-cache-rows", type=int, default=0,
                        help="optional revisioned Worker cache limit for durable-slg")
    parser.add_argument("--event-work-marker-delta", action="store_true",
                        help="enable event marker delta proof for durable-slg")
    parser.add_argument("--event-work-marker-departures", action="store_true",
                        help="enable exact departure marker proof with the SLG marker delta")
    parser.add_argument("--event-timer-work-cache", action="store_true",
                        help="reuse verified timer rows for durable-slg with --event-work-marker-delta")
    parser.add_argument("--event-settled-work-cache", action="store_true",
                        help="reuse verified settled rows for durable-slg with --event-timer-work-cache")
    parser.add_argument("--event-deadline-work-index", action="store_true",
                        help="enable the persistent deadline index for durable-slg with --event-settled-work-cache")
    parser.add_argument("--worker-tick-catchup", action="store_true",
                        help="retain up to two older Tick deadlines on the single V5 SLG cadence")
    parser.add_argument("--event-deadline-paged-projection", action="store_true",
                        help="opt into sparse projection pages in the same V5 workload")
    parser.add_argument("--event-work-marker-watch", action="store_true",
                        help="prove revisioned SLG marker inventory from an etcd Watch")
    parser.add_argument("--durable-event-timer-transfer", action="store_true",
                        help="enable direct due timer transfers for durable-slg")
    parser.add_argument("--durable-event-timer-target-finalize", action="store_true",
                        help="delegate newly prepared V5 due timer transfers to their target Worker")
    parser.add_argument("--durable-event-timer-topology-hint", action="store_true",
                        help="reuse the observed topology for cross-cell V5 timers")
    parser.add_argument("--durable-event-timer-activation", action="store_true",
                        help="enable read-only timer handoff notification for durable-slg")
    parser.add_argument("--durable-sticky-ownership", action="store_true",
                        help="retain authority during movement for durable-slg or durable-cross-10k")
    parser.add_argument("--sticky-motion-marker-delta", action="store_true",
                        help="prove 10k sticky MMO motion markers from a bounded delta")
    parser.add_argument("--sticky-motion-compact-read-fusion", action="store_true",
                        help="merge bounded physical compact motion reads with marker proofs")
    parser.add_argument("--sticky-motion-prelock-read", action="store_true",
                        help="read compact motion candidates before waiting for the motion lock")
    parser.add_argument("--sticky-motion-page-guards", action="store_true",
                        help="enable the compact motion page guard treatment")
    parser.add_argument("--sticky-motion-page-wire-v2", action="store_true",
                        help="encode new guarded motion pages with the compact v2 wire format")
    parser.add_argument("--sticky-motion-guard-reuse", action="store_true",
                        help="reuse compact bases proved by the current cohort guard")
    parser.add_argument("--sticky-motion-guard-reuse-rebase", action="store_true",
                        help="refresh cached compact rows from acknowledged in-Tick velocity writes")
    parser.add_argument("--sticky-motion-tick-velocity", action="store_true",
                        help="merge guarded velocity commands into the motion Tick transaction")
    add_tick_velocity_wait_argument(parser)
    parser.add_argument("--sticky-motion-guarded-route-hint", action="store_true",
                        help="refresh trusted guarded velocity routes from acknowledged replies")
    parser.add_argument("--sticky-motion-base-hints", action="store_true",
                        help="prove compact physical base revisions in the 10k MMO fixture")
    parser.add_argument("--sticky-motion-marker-prefetch", action="store_true",
                        help="prefetch bounded canonical rows during the 10k sticky marker delta read")
    parser.add_argument("--compare-motion-pages", action="store_true",
                        help="run the shared sticky 10k MMO configuration without motion shortcuts")
    parser.add_argument("--sticky-motion-pages", action="store_true",
                        help="enable compact motion pages in the comparison treatment")
    parser.add_argument("--event-anchored-plans", action="store_true",
                        help="enable the anchored plan fast path for durable-slg")
    parser.add_argument("--slg-troop-parallelism", type=int, choices=range(1, 33), default=0, metavar="1–32",
                        help="opt into phased troop dispatch at this width for durable-slg")
    parser.add_argument("--etcd-retention-seconds", type=int, help="periodic history retention for every voter")
    parser.add_argument("--etcd-quota-backend-bytes", type=int, help="storage quota for each disposable voter")
    etcd_compaction.add_arguments(parser)
    linux_io.add_argument(parser)
    parser.add_argument("--etcd-leader-read-preference", action="store_true",
                        help="prefer current etcd leader for linearizable reads in durable-cross-10k or durable-slg")
    parser.add_argument("--etcd-leader-write-preference", action="store_true",
                        help="prefer an observed etcd leader for the first SLG write attempt")
    parser.add_argument("--durable-motion-ack-velocity", action="store_true",
                        help="enable guarded inputs from acknowledged motion proofs in durable-cross-10k")
    args = parser.parse_args()
    try:
        validate_btrfs_nocow(args.btrfs_nocow, args.mode, ("A1",))
        mmo_duration_seconds(args.mode, args.mmo_duration_seconds)
        mmo_setup_budget_seconds(args.mode, args.mmo_setup_budget_seconds)
        mmo_compaction_tuning(args.mode, args.etcd_compaction_batch_limit, args.etcd_compaction_sleep_ms)
        validate_linux_io_mode(args.linux_io_sample_ms, args.mode)
        validate_mmo_motion_pages(args.mode, sticky=args.durable_sticky_ownership, compare=args.compare_motion_pages,
                                  pages=args.sticky_motion_pages, marker_delta=args.sticky_motion_marker_delta,
                                  marker_prefetch=args.sticky_motion_marker_prefetch,
                                  motion_ack_velocity=args.durable_motion_ack_velocity, base_hints=args.sticky_motion_base_hints,
                                  compact_fusion=args.sticky_motion_compact_read_fusion, prelock_read=args.sticky_motion_prelock_read,
                                  page_guards=args.sticky_motion_page_guards, guard_reuse=args.sticky_motion_guard_reuse,
                                  tick_velocity=args.sticky_motion_tick_velocity,
                                  guarded_route_hint=args.sticky_motion_guarded_route_hint,
                                  tick_velocity_max_wait_ms=args.sticky_motion_tick_velocity_max_wait_ms,
                                  guard_reuse_rebase=args.sticky_motion_guard_reuse_rebase,
                                  page_wire_v2=args.sticky_motion_page_wire_v2)
    except ValueError as err:
        parser.error(str(err))
    if (args.mode == "durable-slg") != (args.slg_size is not None):
        parser.error("--slg-size is required with and exclusive to --mode durable-slg")
    for enabled, flag in ((args.replica_spatial_index, "--replica-spatial-index"),
                          (args.slg_chunk_coverage, "--slg-chunk-coverage"),
                          (args.slg_focused_cameras, "--slg-focused-cameras")):
        if enabled and not args.slg_size:
            parser.error(f"{flag} requires durable-slg")
    if not 0 <= args.work_cache_rows <= MAX_SLG_WORK_CACHE_ROWS or (args.work_cache_rows and not args.slg_size):
        parser.error("--work-cache-rows requires durable-slg and must be between 0 and 16384")
    if args.event_work_marker_delta and not args.slg_size:
        parser.error("--event-work-marker-delta requires durable-slg")
    if args.event_work_marker_departures and not args.event_work_marker_delta:
        parser.error("--event-work-marker-departures requires --event-work-marker-delta")
    if args.event_work_marker_watch and (not args.slg_size or not args.event_work_marker_delta):
        parser.error("--event-work-marker-watch requires durable-slg and --event-work-marker-delta")
    if args.event_timer_work_cache and (not args.slg_size or not args.event_work_marker_delta):
        parser.error("--event-timer-work-cache requires durable-slg and --event-work-marker-delta")
    if args.event_settled_work_cache and (not args.slg_size or not args.event_timer_work_cache):
        parser.error("--event-settled-work-cache requires durable-slg and --event-timer-work-cache")
    if args.event_deadline_work_index and (not args.slg_size or
                                            not args.event_settled_work_cache or not args.event_work_marker_delta):
        parser.error("--event-deadline-work-index requires durable-slg, --event-settled-work-cache and --event-work-marker-delta")
    if args.worker_tick_catchup and (args.mode != "durable-slg" or not args.event_deadline_work_index):
        parser.error("--worker-tick-catchup requires durable-slg and --event-deadline-work-index")
    if args.event_deadline_paged_projection and not args.event_deadline_work_index:
        parser.error("--event-deadline-paged-projection requires --event-deadline-work-index")
    if args.durable_event_timer_transfer and not args.slg_size:
        parser.error("--durable-event-timer-transfer requires durable-slg")
    if args.durable_event_timer_target_finalize and (not args.durable_event_timer_transfer or
                                               not args.event_deadline_work_index or args.durable_sticky_ownership):
        parser.error("--durable-event-timer-target-finalize requires --durable-event-timer-transfer and --event-deadline-work-index with spatially coupled ownership")
    if args.durable_event_timer_topology_hint and not args.durable_event_timer_target_finalize:
        parser.error("--durable-event-timer-topology-hint requires --durable-event-timer-target-finalize")
    if args.durable_event_timer_activation and not args.durable_event_timer_transfer:
        parser.error("--durable-event-timer-activation requires --durable-event-timer-transfer")
    if args.durable_sticky_ownership and args.mode not in ("durable-slg", "durable-cross-10k"):
        parser.error("--durable-sticky-ownership requires durable-slg or durable-cross-10k")
    if args.sticky_motion_marker_delta and (args.mode != "durable-cross-10k" or not args.durable_sticky_ownership):
        parser.error("--sticky-motion-marker-delta requires durable-cross-10k and --durable-sticky-ownership")
    if args.sticky_motion_marker_prefetch and not args.sticky_motion_marker_delta:
        parser.error("--sticky-motion-marker-prefetch requires --sticky-motion-marker-delta")
    if args.event_anchored_plans and not args.slg_size:
        parser.error("--event-anchored-plans requires durable-slg")
    if args.slg_troop_parallelism and not args.slg_size:
        parser.error("--slg-troop-parallelism requires durable-slg")
    if args.etcd_retention_seconds is not None and args.etcd_retention_seconds <= 0:
        parser.error("--etcd-retention-seconds must be positive")
    if args.etcd_quota_backend_bytes is not None and args.etcd_quota_backend_bytes <= 0:
        parser.error("--etcd-quota-backend-bytes must be positive")
    if args.etcd_leader_read_preference and args.mode not in ("durable-cross-10k", "durable-slg"):
        parser.error("--etcd-leader-read-preference requires --mode durable-cross-10k or durable-slg")
    if args.etcd_leader_write_preference and args.mode != "durable-slg":
        parser.error("--etcd-leader-write-preference requires --mode durable-slg")
    if args.etcd_leader_write_preference and not args.etcd_leader_read_preference:
        parser.error("--etcd-leader-write-preference requires --etcd-leader-read-preference")
    if args.durable_motion_ack_velocity and args.mode != "durable-cross-10k":
        parser.error("--durable-motion-ack-velocity requires --mode durable-cross-10k")
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    fixture = stage_fixture(args.source.resolve(), root, args.etcd.resolve(strict=True))
    labels = {"pilot": ("A1", "B1"), "formal": ("A1", "B1", "B2", "A2"),
              "durable-cross": ("A1",), "durable-hotspot": ("A1",), "durable-cross-10k": ("A1",),
              "durable-slg": ("A1",)}
    for label in labels[args.mode]:
        run_case(fixture, root, label, args.mode, retention_seconds=args.etcd_retention_seconds,
                 quota_backend_bytes=args.etcd_quota_backend_bytes, slg_size=args.slg_size,
                 work_cache_rows=args.work_cache_rows, event_work_marker_delta=args.event_work_marker_delta,
                 replica_spatial_index=args.replica_spatial_index, slg_chunk_coverage=args.slg_chunk_coverage,
                 slg_focused_cameras=args.slg_focused_cameras,
                 troop_parallelism=args.slg_troop_parallelism,
                 event_work_marker_departures=args.event_work_marker_departures,
                 event_timer_work_cache=args.event_timer_work_cache,
                 event_settled_work_cache=args.event_settled_work_cache,
                 durable_event_timer_transfer=args.durable_event_timer_transfer,
                 etcd_leader_read_preference=args.etcd_leader_read_preference,
                 etcd_leader_write_preference=args.etcd_leader_write_preference,
                 event_work_marker_watch=args.event_work_marker_watch,
                 event_anchored_plans=args.event_anchored_plans,
                 durable_motion_ack_velocity=args.durable_motion_ack_velocity,
                 event_deadline_work_index=args.event_deadline_work_index,
                 worker_tick_catchup=args.worker_tick_catchup,
                 event_deadline_paged_projection=args.event_deadline_paged_projection,
                 durable_event_timer_activation=args.durable_event_timer_activation,
                 durable_event_timer_target_finalize=args.durable_event_timer_target_finalize,
                 durable_event_timer_topology_hint=args.durable_event_timer_topology_hint,
                 durable_sticky_ownership=args.durable_sticky_ownership,
                 sticky_motion_marker_delta=args.sticky_motion_marker_delta,
                 sticky_motion_marker_prefetch=args.sticky_motion_marker_prefetch,
                 sticky_motion_base_hints=args.sticky_motion_base_hints,
                 sticky_motion_compact_read_fusion=args.sticky_motion_compact_read_fusion,
                 sticky_motion_prelock_read=args.sticky_motion_prelock_read,
                 sticky_motion_page_guards=args.sticky_motion_page_guards,
                 sticky_motion_page_wire_v2=args.sticky_motion_page_wire_v2,
                 sticky_motion_guard_reuse=args.sticky_motion_guard_reuse,
                 sticky_motion_guard_reuse_rebase=args.sticky_motion_guard_reuse_rebase,
                 sticky_motion_tick_velocity=args.sticky_motion_tick_velocity,
                 sticky_motion_guarded_route_hint=args.sticky_motion_guarded_route_hint,
                 sticky_motion_tick_velocity_max_wait_ms=args.sticky_motion_tick_velocity_max_wait_ms,
                 linux_io_sample_ms=args.linux_io_sample_ms,
                 mmo_duration=args.mmo_duration_seconds, mmo_setup_budget=args.mmo_setup_budget_seconds,
                 compare_motion_pages=args.compare_motion_pages,
                 sticky_motion_pages=args.sticky_motion_pages, compaction_batch_limit=args.etcd_compaction_batch_limit,
                 compaction_sleep_ms=args.etcd_compaction_sleep_ms, btrfs_nocow=args.btrfs_nocow)


if __name__ == "__main__":
    main()
