#!/usr/bin/env python3
"""Run one loaded primary Worker failure against a fresh local Linux fixture."""

import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import signal
import subprocess
from tempfile import TemporaryDirectory
import time

import capacity
from capacity_resources import ResourceTarget, collect_resources, write_resource_observation
from gateway_recovery_acceptance import preflight
from loaded_gateway_majority import GATEWAY_MAJORITY_FILE, collect_gateway_majority
from loaded_quorum_fault import stop_leader
from loaded_recovery_modes import (
    GUARDED_BACKUP_ROUTE_EVIDENCE, GUARDED_BACKUP_ROUTE_FIELD, GUARDED_BACKUP_ROUTE_FLAG, GUARDED_INPUT_ENDPOINTS,
    LEASE_SECONDS, MODES, PRECISE_WORKER_FAULT_FLAG, REPLICA_QUERY_PARALLELISM_FIELD, REPLICA_QUERY_PARALLELISM_FLAG,
    SEED, SETUP_BUDGET_FLAG, SOAK_COMPACTION_LIMIT_FLAG, STANDBY_COLD_READ_BEFORE, STANDBY_COLD_READ_CONFIGS,
    STANDBY_COLD_READ_FIELD, STANDBY_COLD_READ_FLAG, STANDBY_FAILURE_PROBE_BEFORE, STANDBY_FAILURE_PROBE_CONFIG,
    STANDBY_FAILURE_PROBE_FIELD, STANDBY_FAILURE_PROBE_FLAG,
    STICKY_25K_SOAK_MODE, STICKY_MODES, TICK_HZ, WORKER_FAULT_PREPARE_NS, setup_budget, setup_wait_elapsed,
    soak_compaction_tuning, validate_precise_fault_mode, validate_precise_fault_timing, validate_replica_query_parallelism,
    validate_guarded_backup_route, validate_standby_cold_read, validate_standby_failure_probe,
)
from remote_acceptance import save_json, scrub
from worker_cadence import collect_worker_ticks
from workload_schedule import summarize_bot_schedule


BIN = Path("/fixture/bin")
COMPACT_MOTION_POLICY_KEYS = (
    "durable_sticky_ownership", "sticky_motion_pages", "sticky_motion_marker_delta",
    "scoped_work_index", "revisioned_work_index", "fused_work_tick_read", "revision_hinted_work_tick_read",
    "durable_handoff_batch", "durable_target_commit", "durable_motion_ack_velocity", "sticky_motion_marker_prefetch",
)
GUARDED_MOTION_V2_KEYS = (
    "durable_motion_ack_velocity", "etcd_leader_read_preference", "sticky_motion_page_guards",
    "sticky_motion_page_wire_v2", "sticky_motion_base_hints", "sticky_motion_guard_reuse",
    "sticky_motion_guard_reuse_rebase", "sticky_motion_tick_velocity", "sticky_motion_guarded_route_hint",
)
GUARDED_MOTION_V2_STORAGE = {"retention_seconds": 30, "quota_backend_bytes": 6 * 1024**3}
GUARD_FULL_SAMPLE_SERIES = b'dwe_world_work_tick_compact_guard_reuse_total{kind="full_samples"}'


@dataclass(frozen=True)
class Worker:
    process: subprocess.Popen
    public: str
    metrics: str


def clock_pair():
    start = time.monotonic_ns()
    wall = time.time_ns()
    return {"monotonic_ns": (start + time.monotonic_ns()) // 2, "unix_ns": wall}


@contextmanager
def bot_process(command, output):
    with (output / "bot-report.json").open("w") as report, (output / "bot.log").open("w") as log:
        with subprocess.Popen(command, stdout=report, stderr=log) as bot:
            try:
                yield bot
            finally:
                if bot.poll() is None:
                    bot.kill()
                    bot.wait(timeout=3)


def wait_file(path, child, decode, timeout, *, poll_seconds=.025):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise ValueError(f"fixture subprocess exited {child.returncode} before {path.name}")
        try:
            return decode(path.read_text())
        except (FileNotFoundError, ValueError):
            time.sleep(poll_seconds)
    raise ValueError(f"timeout waiting for {path.name}")


def read_nonce(path, probe, source, *, timeout=35, poll_seconds=.025):
    row = wait_file(path, probe, json.loads, timeout, poll_seconds=poll_seconds)
    nonce = row.get("nonce")
    if row.get("source") != source or not isinstance(nonce, str) or len(nonce) != 32:
        raise ValueError("fault nonce does not identify the fixture source")
    return row


def mark(path, nonce):
    pending = path.with_suffix(".pending")
    pending.write_text(nonce + "\n")
    pending.replace(path)


@contextmanager
def fence_process(config, actor, source, successor, output, fixture, *, arm_timeout_seconds=90):
    command = [str(BIN / "loadedrecovery"), "-mesh", str(config), "-entity", str(actor),
               "-source", source, "-successor", successor]
    if fixture:
        command.extend(("-fixture-timer", fixture["timer_id"]))
    if arm_timeout_seconds > 180:
        command.extend(("-handshake-timeout", f"{arm_timeout_seconds}s"))
    with (output / "fence.log").open("w") as log:
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log) as proc:
            try:
                yield proc
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=3)


def fence_line(proc, expected, timeout=10):
    if not select.select([proc.stdout], [], [], timeout)[0]:
        raise ValueError(f"fence witness did not report {expected}")
    line = proc.stdout.readline(4097)
    if not line.endswith(b"\n") or len(line) > 4096:
        raise ValueError(f"fence witness did not provide bounded {expected} evidence")
    row = json.loads(line)
    if row.get("status") != expected:
        raise ValueError(f"fence witness did not confirm {expected}")
    return row


def worker_command(config, node, public, metrics, stores):
    address = public.removeprefix("http://")
    return [str(BIN / "worldd"), "-mesh", str(config), "-node", node, "-listen", address,
            "-advertise", public, "-ops-listen", metrics, "-store", ",".join(stores)]


def fixture_config(active_count, source, successor, cell, endpoints, sticky=False, *, sticky_motion_pages=False,
                   guarded_motion_v2=False):
    if sticky_motion_pages and not sticky:
        raise ValueError("compact motion pages require the sticky standby configuration")
    if guarded_motion_v2 and not sticky_motion_pages:
        raise ValueError("--guarded-motion-v2 requires --sticky-motion-pages")
    config = capacity.mesh_config(active_count, "mmo", argparse.Namespace(world_size=4096, chunk_size=16, tick_hz=TICK_HZ))
    config.update({
        "world": "dwe-linux-recovery-" + secrets.token_hex(8),
        "store_endpoints": endpoints, "member_lease_ttl": LEASE_SECONDS * 1_000_000_000,
        "standby": [{"cell": cell, "node": successor}], "scoped_work_index": True,
        "revisioned_work_index": True, "fused_work_tick_read": True,
        "revision_hinted_work_tick_read": True, "durable_tick_parallelism": 8,
        "durable_handoff_batch": True, "durable_target_commit": True, "durable_motion_batch_size": 94,
    })
    if sticky:
        config["durable_sticky_ownership"] = True
    if sticky_motion_pages:
        config.update(sticky_motion_pages=True, sticky_motion_marker_delta=True)
        for shortcut in ("fused_work_tick_read", "revision_hinted_work_tick_read", "durable_handoff_batch", "durable_target_commit"):
            config.pop(shortcut)
    if guarded_motion_v2:
        config.update(dict.fromkeys(GUARDED_MOTION_V2_KEYS, True))
    if not any(item["cell"] == cell and item["node"] == source for item in config["assignments"]):
        raise ValueError("configured source does not match the load fixture")
    return config


def recovery_command(config, settings, output, stores, gateway, token, source, successor, addresses, *, arm_timeout_seconds=90):
    return ["python3", "-B", "/fixture/tools/gateway_recovery_acceptance.py", "--local-smoke",
            "--mesh", str(config), "--test-world", settings["world"], "--output", str(output),
            "--worldctl", str(BIN / "worldctl"), "--store", ",".join(stores), "--gateway", gateway,
            "--join-token-file", str(token), "--source", source, "--source-endpoint", addresses[source],
            "--successor", successor, "--successor-endpoint", addresses[successor],
            "--arm-timeout", str(arm_timeout_seconds), "--recovery-timeout", "45", "--request-timeout", "2", "--probe-ms", "100"]


def wait_for_load_time(at, *children, precise=False):
    while (remaining := at - time.time_ns()) > 0:
        if any(child.poll() is not None for child in children):
            raise ValueError("background load or the armed probe ended before the planned fault")
        time.sleep(min(.025, remaining / 1_000_000_000) if precise else .025)


def sample_guarded_successor(address, bot, *, wait_for_full_sample=False):
    # The placed recovery timer requires an exact row while it remains pending.
    # After settlement, allow a later Tick to exercise complete warm reuse.
    deadline = time.monotonic() + 10
    while True:
        started = time.monotonic_ns()
        body = capacity.fetch_worker_metrics(address)
        ended = time.monotonic_ns()
        if (not wait_for_full_sample or time.monotonic() >= deadline or bot.poll() is not None
                or any(line.startswith(GUARD_FULL_SAMPLE_SERIES + b" ") and int(line.split()[1]) > 0
                       for line in body.splitlines())):
            return body, {"started_ns": started, "ended_ns": ended}
        time.sleep(.25)


def capture_standby_metrics(output, operator, address, phase):
    started = time.monotonic_ns()
    metrics = capacity.fetch_worker_metrics(address)
    span = {"started_ns": started, "ended_ns": time.monotonic_ns()}
    if operator.get("standby_leader_writes", False):
        (output / f"standby-writes-{phase}.prom").write_bytes(metrics)
        operator.setdefault("standby_preference_samples", {})[phase] = span
    if phase == "before" and STANDBY_COLD_READ_FIELD in operator:
        (output / STANDBY_COLD_READ_BEFORE).write_bytes(metrics)
        operator["standby_cold_before_sample"] = span
    if phase == "before" and STANDBY_FAILURE_PROBE_FIELD in operator:
        (output / STANDBY_FAILURE_PROBE_BEFORE).write_bytes(metrics)
        operator["standby_failure_probe_before_sample"] = span


def worker_fault_preparation_budget(fault_at):
    remaining = fault_at - time.time_ns()
    if remaining <= 0:
        raise ValueError("precise Worker fault preparation did not finish before the scheduled boundary")
    return remaining / 1_000_000_000


def prepare_worker_fault(output, operator, workers, settings, bot, probe, armed, fault_at, minimum_reals):
    source, successor = operator["source"], operator["successor"]
    primary = workers[source].process
    precise = operator.get("precise_worker_fault", False)
    observation = None
    if precise:
        wait_for_load_time(fault_at - WORKER_FAULT_PREPARE_NS, bot, probe, primary, precise=True)
        observation = {"scheduled_unix_ns": fault_at, "preparation_started": clock_pair()}
        operator["worker_fault_timing"] = observation
        # preflight uses two bounded HTTP requests sharing the remaining pre-fault interval.
        timeout = worker_fault_preparation_budget(fault_at) / 2
    else:
        wait_for_load_time(fault_at, bot, probe)
        timeout = 2
    operator["standby_before"] = preflight(workers[successor].public, settings, successor, operator["cell"], source, timeout)
    if precise:
        observation["standby_checked_monotonic_ns"] = time.monotonic_ns()
        source_metrics = capacity.fetch_worker_metrics(workers[source].metrics,
                                                       timeout=worker_fault_preparation_budget(fault_at))
        observation["source_metrics_read_monotonic_ns"] = time.monotonic_ns()
    else:
        source_metrics = capacity.fetch_worker_metrics(workers[source].metrics)
    (output / "source-at-permit.prom").write_bytes(source_metrics)
    values = [line.split()[1] for line in source_metrics.decode().splitlines() if line.startswith("dwe_world_real_entities ")]
    if len(values) != 1 or int(values[0]) < minimum_reals:
        raise ValueError(f"source Worker did not prove {minimum_reals} real entities at the fault")
    operator["source_real_entities_at_fault"] = int(values[0])
    rec_dir = output / "recovery"
    if precise:
        observation["requested_monotonic_ns"] = time.monotonic_ns()
        worker_fault_preparation_budget(fault_at)
    mark(rec_dir / "fault-request", armed["nonce"])
    permit_path = rec_dir / "fault-permit.json"
    if precise:
        permit = read_nonce(permit_path, probe, source, timeout=worker_fault_preparation_budget(fault_at),
                            poll_seconds=.005)
        observation["permit_received"] = clock_pair()
        worker_fault_preparation_budget(fault_at)
        wait_for_load_time(fault_at, bot, probe, primary, precise=True)
    else:
        permit = read_nonce(permit_path, probe, source)
    if permit["nonce"] != armed["nonce"] or bot.poll() is not None or primary.poll() is not None or (
            precise and probe.poll() is not None):
        raise ValueError("fault permit does not cover the live background load and source")
    if precise:
        prekill = clock_pair()
        observation["prekill"] = prekill
        validate_precise_fault_timing(observation, fault_at, permit["permit_monotonic_ns"])
        return prekill["monotonic_ns"]
    return time.monotonic_ns()


def inject_fault(output, operator, workers, config, settings, recovery, bot, beginning, *, voters=()):
    source, successor = operator["source"], operator["successor"]
    primary = workers[source].process
    rec_dir = output / "recovery"
    workload = MODES[operator["mode"]]
    placement_mode = workload.placement
    if placement_mode:
        timer_at = beginning + workload.placement_timer_seconds * 1_000_000_000
        recovery = [*recovery, "--fixture-placement", placement_mode, "--fixture-timer-at-ns", str(timer_at)]
    if voters:
        # Warm the guarded workload before creating the held timer, while still
        # admitting the original Gateway session before the first fault.
        wait_for_load_time(beginning + 8_000_000_000, bot)
        (output / "source-before-armed.prom").write_bytes(capacity.fetch_worker_metrics(workers[source].metrics))
    with capacity.process(recovery, output / "recovery.log") as probe:
        armed = read_nonce(rec_dir / "armed.json", probe, source)
        actor = armed.get("player")
        if type(actor) is not int or actor < 1:
            raise ValueError("armed recovery marker omits the held player")
        fixture = armed.get("fixture_placement")
        if placement_mode and (not isinstance(fixture, dict) or fixture.get("mode") != placement_mode
                               or fixture.get("timer_at_unix_ns") != timer_at):
            raise ValueError("armed placement does not match the fixture timer or policy")
        with fence_process(config, actor, source, successor, output, fixture,
                           arm_timeout_seconds=workload.arm_timeout_seconds) as fence:
            operator["fence_before"] = fence_line(fence, "armed")
            fault_at = beginning + workload.worker_fault_seconds * 1_000_000_000
            if voters:
                leader_at = beginning + workload.leader_fault_seconds * 1_000_000_000
                wait_for_load_time(leader_at, bot, probe)
                result = stop_leader(BIN / "etcdctl", voters, bot, clock_pair)
                save_json(output / "leader-fault.json", result)
                if time.time_ns() >= fault_at:
                    raise ValueError("leader recovery consumed the interval before the planned Worker fault")
            if (operator.get("standby_leader_writes", False) or STANDBY_COLD_READ_FIELD in operator or
                    STANDBY_FAILURE_PROBE_FIELD in operator):
                wait_for_load_time(fault_at - 1_000_000_000, bot, probe)
                capture_standby_metrics(output, operator, workers[successor].metrics, "before")
            kill_started = prepare_worker_fault(output, operator, workers, settings, bot, probe, armed, fault_at,
                                                workload.minimum_source_reals)
            operator.update(bot_alive_at_fault=True, fault_started_monotonic_ns=kill_started)
            primary.kill()
            if operator.get("precise_worker_fault", False):
                operator["worker_fault_timing"]["signal_returned"] = clock_pair()
            operator["source_exit_code"] = primary.wait(timeout=3)
            done = clock_pair()
            operator.update(fault_completed_monotonic_ns=done["monotonic_ns"], fault_wall_unix_ns=done["unix_ns"])
            if operator["source_exit_code"] != -signal.SIGKILL:
                raise ValueError("source did not exit from the commanded SIGKILL")
            mark(rec_dir / "fault-applied", armed["nonce"])
            operator["recovery_exit_code"] = probe.wait(timeout=50)
            operator["recovery_exited_monotonic_ns"] = time.monotonic_ns()
            operator["bot_alive_at_recovery"] = bot.poll() is None
            if operator["recovery_exit_code"] != 0 or not operator["bot_alive_at_recovery"]:
                raise ValueError("original Gateway session did not recover within the live workload")
            fence.stdin.write(b"after\n")
            fence.stdin.flush()
            operator["fence_evidence"] = fence_line(fence, "passed")
            if operator.get("standby_leader_writes", False):
                capture_standby_metrics(output, operator, workers[successor].metrics, "after")
            if fixture:
                remaining = (timer_at - time.time_ns()) / 1_000_000_000
                operator["timer_evidence"] = fence_line(fence, "settled", timeout=max(10, remaining + 15))
                operator["timer_observed_monotonic_ns"] = time.monotonic_ns()
                operator["bot_alive_at_timer"] = bot.poll() is None
                if not operator["bot_alive_at_timer"]:
                    raise ValueError("Bot ended before timer settlement was independently verified")
            if settings.get("sticky_motion_page_wire_v2"):
                body, span = sample_guarded_successor(workers[successor].metrics, bot, wait_for_full_sample=bool(voters))
                (output / "successor-after-recovery.prom").write_bytes(body)
                operator["successor_guarded_sample"] = span
            if fence.wait(timeout=3) != 0:
                raise ValueError("fence witness returned a failure")
            if voters:
                receipts = collect_gateway_majority(output, BIN / "worldctl", scope=settings)
                save_json(output / GATEWAY_MAJORITY_FILE, receipts)


def wait_for_load_start(marker, bot, operator):
    override = operator.get("setup_budget_seconds")
    seconds = setup_budget(operator["mode"], override)
    evidence = None
    if override is not None:
        evidence = operator["setup_wait"] = {"started": clock_pair()}
    beginning = wait_file(marker, bot, lambda text: int(text.strip()), seconds)
    if evidence is not None:
        evidence["marker_observed"] = clock_pair()
        setup_wait_elapsed(evidence, beginning, seconds)
    return beginning


def measure(output, operator, workers, config, recovery, marker, targets, bot_args, *, leader_first=False):
    settings = json.loads(config.read_text())
    operator["clock_before"] = clock_pair()
    failure = None
    with bot_process(bot_args, output) as bot, collect_worker_ticks(
        output / "worker-ticks.jsonl", workers, 250, lambda member: capacity.fetch_worker_metrics(workers[member].metrics)
    ), collect_resources(marker, targets, 2000, 0) as capture:
        operator["bot_pid"] = bot.pid
        workload = MODES[operator["mode"]]
        beginning = wait_for_load_start(marker, bot, operator)
        operator["bot_start_marker_unix_ns"] = beginning
        try:
            inject_fault(output, operator, workers, config, settings, recovery, bot, beginning,
                         voters=targets if leader_first else ())
        except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as err:
            failure = err
        operator["bot_exit_code"] = bot.wait(timeout=workload.duration_seconds + 15)
        operator["bot_exited_monotonic_ns"] = time.monotonic_ns()
    operator["clock_after"] = clock_pair()
    report = json.loads((output / "bot-report.json").read_text())
    save_json(output / "bot-schedule.json", summarize_bot_schedule(report, None, 250))
    write_resource_observation(output, capture, report, "mmo", argparse.Namespace(
        profile_worker=None, worker_gomaxprocs=None, etcd_gomaxprocs=None, bot_gomaxprocs=None))
    if failure is not None:
        raise failure


def run(mode, output, operator, *, sticky_motion_pages=False, guarded_motion_v2=False, leader_first=False,
        mmo_round_recovery=False, etcd_native_kv=False, standby_leader_writes=False, compaction_batch_limit=None,
        precise_worker_fault=False, setup_budget_seconds=None, replica_query_parallelism=None,
        standby_cold_read_parallelism=None, guarded_backup_route=False, standby_failure_probe_ms=None):
    validate_standby_failure_probe(mode, standby_failure_probe_ms, guarded_motion_v2=guarded_motion_v2)
    validate_guarded_backup_route(mode, guarded_backup_route, guarded_motion_v2=guarded_motion_v2)
    validate_replica_query_parallelism(mode, replica_query_parallelism)
    validate_standby_cold_read(mode, standby_cold_read_parallelism, guarded_motion_v2=guarded_motion_v2)
    setup_budget(mode, setup_budget_seconds)
    compaction = soak_compaction_tuning(mode, compaction_batch_limit, guarded_motion_v2=guarded_motion_v2)
    validate_precise_fault_mode(mode, precise_worker_fault, mmo_round_recovery=mmo_round_recovery)
    if mode == STICKY_25K_SOAK_MODE and not mmo_round_recovery:
        raise ValueError("the soak mode requires --mmo-round-recovery")
    if sticky_motion_pages and mode not in STICKY_MODES:
        raise ValueError("--sticky-motion-pages requires a sticky recovery mode")
    if guarded_motion_v2 and not sticky_motion_pages:
        raise ValueError("--guarded-motion-v2 requires --sticky-motion-pages")
    if leader_first and not guarded_motion_v2:
        raise ValueError("--leader-first requires --guarded-motion-v2")
    if mmo_round_recovery and not leader_first:
        raise ValueError("--mmo-round-recovery requires --leader-first")
    if etcd_native_kv and not guarded_motion_v2:
        raise ValueError("--etcd-native-kv requires --guarded-motion-v2")
    if standby_leader_writes and not leader_first:
        raise ValueError("--standby-leader-writes requires --leader-first")
    if standby_leader_writes:
        operator["standby_leader_writes"] = True
    if precise_worker_fault:
        operator["precise_worker_fault"] = True
    if setup_budget_seconds is not None:
        operator["setup_budget_seconds"] = setup_budget_seconds
    workload = MODES[mode]
    active = [f"node-{i}" for i in range(workload.workers)]
    # These strips share edges of equal length. The hotspot workload chooses
    # the first shared edge, between node-0 and node-1.
    source_index = 1 if workload.distribution == "hotspot" else workload.workers // 2
    source, successor = active[source_index], "standby"
    cell = f"cell-{source_index}"
    operator.update(mode=mode, fault_kind="SIGKILL", source=source, successor=successor, cell=cell,
                    unaffected_workers=[member for member in active if member != source],
                    boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip())
    mounts = json.loads((output / "storage-layout.json").read_text())
    if mounts["wal_fs"] == "tmpfs" or mounts["backend_fs"] == "tmpfs":
        raise ValueError("the loaded recovery fixture requires ordinary storage volumes")
    hashes = {}
    binaries = ("worldd", "bot", "gatewayd", "worldctl", "loadedrecovery", "etcd")
    for command in (*binaries, *(("etcdctl",) if leader_first else ())):
        with (BIN / command).open("rb") as binary:
            hashes[command] = hashlib.file_digest(binary, "sha256").hexdigest()
    save_json(output / "binary-sha256.json", hashes)
    nodes = [*active, successor]
    ports = capacity.addresses(7 + 2 * len(nodes))
    publics = {node: "http://" + addr for node, addr in zip(nodes, ports[7:7+len(nodes)], strict=True)}
    metrics = dict(zip(nodes, ports[7+len(nodes):], strict=True))
    gateway = "http://" + ports[6]
    with TemporaryDirectory(prefix="dwe-recovery-", dir=mounts["backend_mount"]) as temp, ExitStack() as services:
        data = Path(temp)
        wal = Path(services.enter_context(TemporaryDirectory(prefix="dwe-recovery-wal-", dir=mounts["wal_mount"])))
        targets = []
        storage_policy = dict(GUARDED_MOTION_V2_STORAGE) if guarded_motion_v2 else {}
        if compaction:
            storage_policy["compaction_batch_limit"] = compaction["batch_limit"]
        stores = capacity.start_etcd(services, str(BIN / "etcd"), data, output, ports[:3], ports[3:6],
                                     targets=targets, wal_dir=wal, **storage_policy)
        config = data / "mesh.json"
        settings = fixture_config(workload.workers, source, successor, cell, stores, workload.placement == "sticky",
                                  sticky_motion_pages=sticky_motion_pages, guarded_motion_v2=guarded_motion_v2)
        if replica_query_parallelism is not None:
            settings[REPLICA_QUERY_PARALLELISM_FIELD] = replica_query_parallelism
            operator[REPLICA_QUERY_PARALLELISM_FIELD] = settings[REPLICA_QUERY_PARALLELISM_FIELD]
        if etcd_native_kv:
            settings["etcd_native_kv"] = True
            operator["etcd_native_kv"] = True
        if sticky_motion_pages:
            operator["compact_motion_policy"] = {key: settings.get(key, False) for key in COMPACT_MOTION_POLICY_KEYS}
        if guarded_motion_v2:
            operator["compact_motion_policy"].update({key: settings[key] for key in GUARDED_MOTION_V2_KEYS})
        if workload.placement is not None:
            operator["placement_fixture"] = {"mode": workload.placement, "lease_seconds": LEASE_SECONDS,
                                             "assignments": settings["assignments"], "bounds": settings["bounds"],
                                             "sticky_geometry": settings.get("durable_sticky_geometry", False)}
        if standby_failure_probe_ms is not None:
            settings[STANDBY_FAILURE_PROBE_CONFIG] = standby_failure_probe_ms * 1_000_000
            operator[STANDBY_FAILURE_PROBE_FIELD] = standby_failure_probe_ms
        config.write_text(json.dumps(settings))
        standby_config = config
        if standby_cold_read_parallelism is not None:
            operator[STANDBY_COLD_READ_FIELD] = standby_cold_read_parallelism
            standby_config = config.with_name("standby-mesh.json")
            standby_config.write_text(json.dumps(settings | {STANDBY_COLD_READ_FIELD: standby_cold_read_parallelism}))
            save_json(output / STANDBY_COLD_READ_CONFIGS, {
                "shared": {"path": str(config), "settings": json.loads(scrub(config.read_bytes(), settings))},
                "standby": {"path": str(standby_config), "settings": json.loads(scrub(standby_config.read_bytes(), settings))},
            })
        if standby_failure_probe_ms is not None:
            operator["standby_failure_probe_config"] = {
                role: {"path": str(path), "grace_ns": json.loads(path.read_text())[STANDBY_FAILURE_PROBE_CONFIG]}
                for role, path in (("shared", config), ("standby", standby_config))
            }
        workers = {}
        commands = {}
        ready = []
        for node in nodes:
            worker_config = standby_config if node == successor else config
            command = worker_command(worker_config, node, publics[node], metrics[node], stores)
            if standby_leader_writes and node == successor:
                command.append("-etcd-leader-write-preference")
            commands[node] = command
            process = services.enter_context(capacity.process(command, output / f"{node}.log"))
            workers[node] = Worker(process, publics[node], metrics[node])
            ready.append((process, publics[node] + "/readyz"))
        if (standby_leader_writes or standby_cold_read_parallelism is not None or guarded_backup_route or
                standby_failure_probe_ms is not None):
            save_json(output / "worker-commands.json", commands)
        join = secrets.token_urlsafe(32)
        token = data / "join-token"
        token.write_text(join)
        ingress = ",".join(publics[node] for node in active)
        gateway_args = [str(BIN / "gatewayd"), "-mesh", str(config), "-worlds", ingress, "-listen", ports[6],
                        "-join-token", join]
        gateway_proc = services.enter_context(capacity.process(gateway_args, output / "gateway.log"))
        ready.append((gateway_proc, gateway + "/healthz"))
        capacity.wait_ready(ready)
        operator["source_pid"] = workers[source].process.pid
        marker = data / "load-start"
        bot_config = config
        if guarded_backup_route:
            if GUARDED_INPUT_ENDPOINTS in settings:
                raise ValueError("the shared mesh already declares guarded input endpoints")
            operator[GUARDED_BACKUP_ROUTE_FIELD] = True
            bot_config = data / "bot-mesh.json"
            bot_config.write_text(json.dumps(settings | {GUARDED_INPUT_ENDPOINTS: [publics[successor]]}))
        bot_args = [str(BIN / "bot"), "-mesh", str(bot_config), "-worlds", ingress,
                    "-scenario", "mmo", "-distribution", workload.distribution, "-entities", str(workload.entities),
                    "-observers", str(workload.observers), "-movers", str(workload.movers),
                    "-duration", f"{workload.duration_seconds}s", "-round-interval", f"{workload.slot_seconds}s",
                    "-seed", str(SEED), "-aoi-limit", "512", "-parallelism", str(workload.parallelism),
                    "-batch-aoi", "-workload-start-file", str(marker)]
        if mmo_round_recovery:
            bot_args.append("-mmo-round-recovery")
            operator["mmo_round_recovery"] = True
        if guarded_backup_route:
            launches = {role: {"binary": argv[0], "mesh": argv[argv.index("-mesh") + 1],
                               "ingress": argv[argv.index("-worlds") + 1].split(",")}
                        for role, argv in (("bot", bot_args), ("gateway", gateway_args))}
            service_meshes = {argv[2] for argv in commands.values()} | {launches["gateway"]["mesh"]}
            save_json(output / GUARDED_BACKUP_ROUTE_EVIDENCE, {
                "version": 1, **launches,
                GUARDED_INPUT_ENDPOINTS: json.loads(bot_config.read_text())[GUARDED_INPUT_ENDPOINTS],
                "service_meshes": {path: json.loads(Path(path).read_text()).get(GUARDED_INPUT_ENDPOINTS)
                                   for path in sorted(service_meshes)},
            })
        recovery = recovery_command(config, settings, output / "recovery", stores, gateway, token, source, successor, publics,
                                    arm_timeout_seconds=workload.arm_timeout_seconds)
        measure(output, operator, workers, config, recovery, marker, targets, bot_args, leader_first=leader_first)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--mode", choices=tuple(MODES), required=True)
    parser.add_argument("--sticky-motion-pages", action="store_true")
    parser.add_argument("--guarded-motion-v2", action="store_true")
    parser.add_argument("--leader-first", action="store_true")
    parser.add_argument("--mmo-round-recovery", action="store_true")
    parser.add_argument("--etcd-native-kv", action="store_true")
    parser.add_argument("--standby-leader-writes", action="store_true")
    parser.add_argument(SOAK_COMPACTION_LIMIT_FLAG, type=int)
    parser.add_argument(PRECISE_WORKER_FAULT_FLAG, action="store_true")
    parser.add_argument(SETUP_BUDGET_FLAG, type=int)
    parser.add_argument(REPLICA_QUERY_PARALLELISM_FLAG, type=int)
    parser.add_argument(STANDBY_COLD_READ_FLAG, type=int,
                        help="use guarded cold-read parallelism on the configured standby Worker")
    parser.add_argument(GUARDED_BACKUP_ROUTE_FLAG, action="store_true")
    parser.add_argument(STANDBY_FAILURE_PROBE_FLAG, type=int)
    args = parser.parse_args()
    try:
        soak_compaction_tuning(args.mode, args.etcd_compaction_batch_limit, guarded_motion_v2=args.guarded_motion_v2)
        validate_precise_fault_mode(args.mode, args.precise_worker_fault, mmo_round_recovery=args.mmo_round_recovery)
        setup_budget(args.mode, args.setup_budget_seconds)
        validate_replica_query_parallelism(args.mode, args.replica_query_parallelism)
        validate_guarded_backup_route(args.mode, args.guarded_backup_route, guarded_motion_v2=args.guarded_motion_v2)
        validate_standby_failure_probe(args.mode, args.standby_failure_probe_ms, guarded_motion_v2=args.guarded_motion_v2)
        validate_standby_cold_read(args.mode, args.standby_cold_read_parallelism,
                                   guarded_motion_v2=args.guarded_motion_v2)
    except ValueError as err:
        parser.error(str(err))
    if args.standby_leader_writes and not args.leader_first:
        parser.error("--standby-leader-writes requires --leader-first")
    if args.sticky_motion_pages and args.mode not in STICKY_MODES:
        parser.error("--sticky-motion-pages requires a sticky recovery mode")
    if args.guarded_motion_v2 and not args.sticky_motion_pages:
        parser.error("--guarded-motion-v2 requires --sticky-motion-pages")
    if args.leader_first and not args.guarded_motion_v2:
        parser.error("--leader-first requires --guarded-motion-v2")
    if args.mmo_round_recovery and not args.leader_first:
        parser.error("--mmo-round-recovery requires --leader-first")
    if args.etcd_native_kv and not args.guarded_motion_v2:
        parser.error("--etcd-native-kv requires --guarded-motion-v2")
    os.umask(0o077)
    operator = {"status": "failed"}
    try:
        run(args.mode, args.output, operator, sticky_motion_pages=args.sticky_motion_pages,
            guarded_motion_v2=args.guarded_motion_v2, leader_first=args.leader_first,
            mmo_round_recovery=args.mmo_round_recovery, etcd_native_kv=args.etcd_native_kv,
            standby_leader_writes=args.standby_leader_writes, compaction_batch_limit=args.etcd_compaction_batch_limit,
            precise_worker_fault=args.precise_worker_fault, setup_budget_seconds=args.setup_budget_seconds,
            replica_query_parallelism=args.replica_query_parallelism,
            standby_cold_read_parallelism=args.standby_cold_read_parallelism,
            guarded_backup_route=args.guarded_backup_route, standby_failure_probe_ms=args.standby_failure_probe_ms)
        operator["status"] = "passed"
    finally:
        save_json(args.output / "operator.json", operator)


if __name__ == "__main__":
    main()
