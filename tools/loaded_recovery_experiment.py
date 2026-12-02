#!/usr/bin/env python3
"""Run a Linux arm64 recovery workload in a disposable loopback-only container."""

import argparse
import csv
import hashlib
from io import StringIO
import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import uuid

import etcd_compaction
import loaded_durable_volumes as durable_volumes
import wal_media_experiment
from loaded_recovery_modes import (
    GUARDED_BACKUP_ROUTE_FIELD, GUARDED_BACKUP_ROUTE_FLAG, MODES, PRECISE_WORKER_FAULT_FLAG, REPLICA_QUERY_PARALLELISM_FIELD, REPLICA_QUERY_PARALLELISM_FLAG,
    SETUP_BUDGET_FLAG, SOAK_COMPACTION_LIMIT_FLAG, STANDBY_COLD_READ_FIELD, STANDBY_COLD_READ_FLAG,
    STANDBY_FAILURE_PROBE_FIELD, STANDBY_FAILURE_PROBE_FLAG, STICKY_25K_SOAK_MODE,
    STICKY_MODES, STRICT_OFFER_MODES, recovery_process_timeout, setup_budget, soak_compaction_tuning,
    validate_guarded_backup_route, validate_precise_fault_mode, validate_replica_query_parallelism, validate_standby_cold_read,
    validate_standby_failure_probe,
)
from wal_media_experiment import BACKEND, BTRFS_NOCOW_TREATMENT, PYTHON, WAL, check, stage_fixture


OWNER = "dwe.loaded-recovery"
INNER = "loaded_recovery_fixture.py"
TOOLS = {"gatewayd": "./cmd/gatewayd", "worldctl": "./cmd/worldctl", "loadedrecovery": "./tools/loadedrecovery"}
ENTRYPOINT = """python3 -B /fixture/mounts.py disk
exec python3 -B /fixture/tools/loaded_recovery_fixture.py "$@"
"""
NOCOW_ENTRYPOINT = ENTRYPOINT.replace("mounts.py disk\n", f"mounts.py {BTRFS_NOCOW_TREATMENT}\n")
DURABLE_ENTRYPOINT = ENTRYPOINT.replace(
    "mounts.py disk\n", "mounts.py disk\npython3 -B /fixture/tools/loaded_durable_volumes.py /evidence\n")
NATIVE_WORLD_BUILD = ('-modfile=etcdgrpc.mod', '-tags=etcdgrpc')


def fixture_platform(goarch):
    if goarch not in ("arm64", "amd64"):
        raise ValueError("loaded recovery requires a Linux arm64 or amd64 fixture")
    return f"linux/{goarch}"


def mount(kind, source, target, *options):
    out = StringIO()
    csv.writer(out, lineterminator="\n").writerow((f"type={kind}", f"src={source}", f"dst={target}", *options))
    return out.getvalue().removesuffix("\n")


def cleanup(token, volumes, evidence):
    steps = []

    def run(*args, required=True):
        argv = ["docker", *args]
        step = {"argv": argv}
        steps.append(step)
        done = subprocess.run(argv, capture_output=True, text=True, timeout=20)
        step.update(exit_code=done.returncode, stdout=done.stdout, stderr=done.stderr)
        if required and done.returncode != 0:
            raise RuntimeError(f"Docker cleanup failed; see {evidence / 'cleanup.json'}")
        return done.stdout.splitlines()

    label = f"label={OWNER}={token}"
    containers = ("container", "ls", "--all", "--filter", label, "--format", "{{.Names}}")
    volumes_list = ("volume", "ls", "--filter", label, "--format", "{{.Name}}")
    try:
        if token in run(*containers):
            # On normal exit --rm does this, including a possible race with this probe.
            run("container", "rm", "-f", token, required=False)
            if token in run(*containers):
                raise RuntimeError(f"Recovery container remains; see {evidence / 'cleanup.json'}")
        owned = set(run(*volumes_list))
        remaining = [name for name in volumes if name in owned]
        if remaining:
            run("volume", "rm", *remaining)
            if set(volumes).intersection(run(*volumes_list)):
                raise RuntimeError(f"Recovery volume remains; see {evidence / 'cleanup.json'}")
    finally:
        (evidence / "cleanup.json").write_text(json.dumps(steps, indent=2) + "\n")


def run_case(fixture, evidence, mode, *, sticky_motion_pages=False, guarded_motion_v2=False, leader_first=False,
             mmo_round_recovery=False, btrfs_nocow=False, etcd_native_kv=False, standby_leader_writes=False,
             compaction_batch_limit=None, precise_worker_fault=False, fixture_goarch="arm64",
             setup_budget_seconds=None, replica_query_parallelism=None, durable_volume_root=None,
             standby_cold_read_parallelism=None, guarded_backup_route=False, standby_failure_probe_ms=None):
    validate_standby_failure_probe(mode, standby_failure_probe_ms, guarded_motion_v2=guarded_motion_v2)
    validate_guarded_backup_route(mode, guarded_backup_route, guarded_motion_v2=guarded_motion_v2)
    root = durable_volumes.volume_root(mode, durable_volume_root, btrfs_nocow=btrfs_nocow)
    validate_replica_query_parallelism(mode, replica_query_parallelism)
    validate_standby_cold_read(mode, standby_cold_read_parallelism, guarded_motion_v2=guarded_motion_v2)
    platform = fixture_platform(fixture_goarch)
    process_timeout = recovery_process_timeout(mode, setup_budget_seconds)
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
    token = "dwe-loaded-recovery-" + uuid.uuid4().hex
    owner = f"{OWNER}={token}"
    data_volume, wal_volume = token + "-data", token + "-wal"
    volumes = (data_volume, wal_volume)
    entrypoint = NOCOW_ENTRYPOINT if btrfs_nocow else DURABLE_ENTRYPOINT if root else ENTRYPOINT
    argv = [
        "docker", "run", "--rm", "--pull", "never", "--platform", platform,
        "--name", token, "--label", owner,
        "--network", "none", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--init",
        "--mount", mount("bind", fixture, "/fixture", "readonly"),
        "--mount", mount("bind", evidence, "/evidence"),
        "--mount", mount("volume", data_volume, BACKEND, "volume-nocopy"),
        "--mount", mount("volume", wal_volume, WAL, "volume-nocopy"),
        "-e", f"TMPDIR={BACKEND}", "-e", "GOMAXPROCS=4",
        "-e", "PATH=/fixture/bin:/usr/local/bin:/usr/bin:/bin", "-e", "PYTHONDONTWRITEBYTECODE=1",
        "--entrypoint", "/bin/sh", PYTHON, "-ec", entrypoint, "loaded-recovery",
        "--mode", mode, "--output", "/evidence",
    ]
    if sticky_motion_pages:
        argv.append("--sticky-motion-pages")
    if guarded_motion_v2:
        argv.append("--guarded-motion-v2")
    if leader_first:
        argv.append("--leader-first")
    if mmo_round_recovery:
        argv.append("--mmo-round-recovery")
    if etcd_native_kv:
        argv.append("--etcd-native-kv")
    if standby_leader_writes:
        argv.append("--standby-leader-writes")
    argv.extend(etcd_compaction.capacity_args(compaction))
    if precise_worker_fault:
        argv.append(PRECISE_WORKER_FAULT_FLAG)
    if setup_budget_seconds is not None:
        argv.extend((SETUP_BUDGET_FLAG, str(setup_budget_seconds)))
    if replica_query_parallelism is not None:
        argv.extend((REPLICA_QUERY_PARALLELISM_FLAG, str(replica_query_parallelism)))
    if standby_cold_read_parallelism is not None:
        argv.extend((STANDBY_COLD_READ_FLAG, str(standby_cold_read_parallelism)))
    if guarded_backup_route:
        argv.append(GUARDED_BACKUP_ROUTE_FLAG)
    if standby_failure_probe_ms is not None:
        argv.extend((STANDBY_FAILURE_PROBE_FLAG, str(standby_failure_probe_ms)))
    (evidence / "command.json").write_text(json.dumps(argv, indent=2) + "\n")
    backing = None
    if root:
        docker_root = check(["docker", "info", "--format", "{{.DockerRootDir}}"], timeout=20)
        backing = durable_volumes.prepare(root, docker_root, token)
    try:
        if backing is not None:
            for record in backing["volumes"]:
                name = record["name"]
                options = durable_volumes.volume_options(record["backing"]["path"])
                create = durable_volumes.create_command(owner, name, options)
                inspect = ["docker", "volume", "inspect", name]
                if check(create, timeout=20) != name:
                    raise RuntimeError("unexpected durable recovery volume name")
                observation = json.loads(check(inspect, timeout=20))
                durable_volumes.verify_inspection(observation, docker_root, owner, name, options)
                record.update(create_argv=create, inspect_argv=inspect, inspection=observation)
            durable_volumes.write(evidence / durable_volumes.JOURNAL, backing)
        else:
            for name in volumes:
                created = check(["docker", "volume", "create", "--driver", "local", "--label", owner, name],
                                timeout=20)
                actual_owner = check(["docker", "volume", "inspect", "--format",
                                      '{{index .Labels "' + OWNER + '"}}', name], timeout=20)
                if created != name or actual_owner != token:
                    raise RuntimeError("unexpected recovery volume identity")
        with (evidence / "fixture.log").open("w") as log:
            try:
                done = subprocess.run(argv, stdout=log, stderr=subprocess.STDOUT,
                                      timeout=process_timeout)
            except subprocess.TimeoutExpired:
                (evidence / "fixture.exit").write_text("timeout\n")
                raise
        (evidence / "fixture.exit").write_text(str(done.returncode) + "\n")
        return done.returncode
    finally:
        cleanup(token, volumes, evidence)
        if backing is not None:
            durable_volumes.remove_backing(backing, evidence)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="clean Git checkout for the native Linux build")
    parser.add_argument("--output", type=Path, required=True, help="parent directory for a new mode evidence directory")
    parser.add_argument("--etcd", type=Path, required=True, help="native Linux etcd extracted from the pinned image")
    parser.add_argument("--mode", choices=tuple(MODES), required=True)
    parser.add_argument("--sticky-motion-pages", action="store_true",
                        help="use compact motion storage and marker delta in the sticky standby fixture")
    parser.add_argument("--guarded-motion-v2", action="store_true",
                        help="enable guarded V2 motion in the compact sticky standby fixture")
    parser.add_argument("--leader-first", action="store_true", help="stop the storage Leader before the Worker fault")
    parser.add_argument("--mmo-round-recovery", action="store_true",
                        help="replay round requests within their original slot during the two-fault fixture")
    parser.add_argument("--etcdctl", type=Path, help="native Linux etcdctl from the same pinned release")
    parser.add_argument("--btrfs-nocow", action="store_true", help="initialize new fixture WAL and data volumes with Btrfs NOCOW")
    parser.add_argument("--etcd-native-kv", action="store_true", help="build Workers with and enable the pinned etcd gRPC KV transport")
    parser.add_argument("--standby-leader-writes", action="store_true",
                        help="prefer the current etcd Leader for standby Worker write transactions")
    parser.add_argument(SOAK_COMPACTION_LIMIT_FLAG, type=int, help="bound native etcd compaction batches in the 600s soak")
    parser.add_argument(PRECISE_WORKER_FAULT_FLAG, action="store_true",
                        help="prepare the Worker fault before its original 600s soak slot boundary")
    parser.add_argument(SETUP_BUDGET_FLAG, type=int, help="allow this many seconds for the 25k soak Bot start marker")
    parser.add_argument(REPLICA_QUERY_PARALLELISM_FLAG, type=int,
                        help="bound concurrent replica queries in the 25k soak (2–16)")
    parser.add_argument(STANDBY_COLD_READ_FLAG, type=int,
                        help="opt the standby Worker into guarded cold inventory read parallelism (2–4)")
    parser.add_argument(durable_volumes.FLAG, type=Path,
                        help="use a mounted ext4 device separate from the Docker data root for the 25k soak")
    parser.add_argument(GUARDED_BACKUP_ROUTE_FLAG, action="store_true",
                        help="allow only the Bot's guarded inputs to try the held standby route in the 25k soak")
    parser.add_argument(STANDBY_FAILURE_PROBE_FLAG, type=int,
                        help="enable corroborated early fencing after this grace in the guarded 25k soak (750–2999 ms)")
    args = parser.parse_args()
    try:
        compaction = soak_compaction_tuning(args.mode, args.etcd_compaction_batch_limit,
                                            guarded_motion_v2=args.guarded_motion_v2)
        validate_precise_fault_mode(args.mode, args.precise_worker_fault, mmo_round_recovery=args.mmo_round_recovery)
        setup_budget(args.mode, args.setup_budget_seconds)
        validate_replica_query_parallelism(args.mode, args.replica_query_parallelism)
        validate_guarded_backup_route(args.mode, args.guarded_backup_route, guarded_motion_v2=args.guarded_motion_v2)
        validate_standby_failure_probe(args.mode, args.standby_failure_probe_ms, guarded_motion_v2=args.guarded_motion_v2)
        validate_standby_cold_read(args.mode, args.standby_cold_read_parallelism,
                                   guarded_motion_v2=args.guarded_motion_v2)
        durable_root = durable_volumes.volume_root(args.mode, args.durable_volume_root, btrfs_nocow=args.btrfs_nocow)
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
    if args.leader_first != (args.etcdctl is not None):
        parser.error("--leader-first and --etcdctl must be used together")
    src = args.source.resolve(strict=True)
    etcd = args.etcd.resolve(strict=True)
    etcdctl = args.etcdctl.resolve(strict=True) if args.leader_first else None
    driver = Path(__file__).resolve()
    host_tools = (driver, Path(wal_media_experiment.__file__).resolve(), driver.with_name("loaded_recovery_modes.py"))
    if compaction:
        host_tools += (Path(etcd_compaction.__file__).resolve(),)
    if not (src / "tools" / INNER).is_file():
        parser.error(f"--source checkout must contain tools/{INNER}")
    for tool in host_tools:
        source_tool = src / "tools" / tool.name
        if not source_tool.is_file() or tool.read_bytes() != source_tool.read_bytes():
            parser.error(f"--source checkout must contain the matching tools/{tool.name}")
    root = args.output.resolve()
    root.mkdir(mode=0o700, exist_ok=True)
    evidence = root / args.mode
    evidence.mkdir(mode=0o700)
    with TemporaryDirectory(prefix=".fixture-", dir=root) as staging:
        stage_root = Path(staging)
        build_flags = NATIVE_WORLD_BUILD if args.etcd_native_kv else ()
        fixture = stage_fixture(src, stage_root, etcd, extra_commands=TOOLS, worldd_build_flags=build_flags)
        metadata = json.loads((stage_root / "build.json").read_text())
        measured_scripts = (*(tool.name for tool in host_tools), INNER, "gateway_recovery_acceptance.py",
                            "remote_acceptance.py", "verify_loaded_recovery.py", "verify_gateway_recovery.py")
        if args.mode in STRICT_OFFER_MODES:
            measured_scripts += ("loaded_recovery_cadence.py",)
        if durable_root is not None:
            measured_scripts += ("loaded_durable_volumes.py",)
        if args.replica_query_parallelism is not None or args.standby_cold_read_parallelism is not None:
            measured_scripts += ("worker_cadence.py",)
        if compaction or args.precise_worker_fault:
            measured_scripts += ("capacity.py",)
        if etcdctl is not None:
            copied = fixture / "bin/etcdctl"
            shutil.copy2(etcdctl, copied)
            with copied.open("rb") as binary:
                metadata["sha256"]["etcdctl"] = hashlib.file_digest(binary, "sha256").hexdigest()
            measured_scripts += ("loaded_quorum_fault.py", "loaded_gateway_majority.py",
                                 "container_host_loss.py", "multihost_tls_probe.py")
        metadata["fixture_sha256"] = {
            name: hashlib.sha256((fixture / "tools" / name).read_bytes()).hexdigest()
            for name in measured_scripts
        }
        if args.btrfs_nocow:
            metadata["mount_initializer_sha256"] = hashlib.sha256((fixture / "mounts.py").read_bytes()).hexdigest()
        if args.setup_budget_seconds is not None:
            metadata["setup_budget_seconds"] = args.setup_budget_seconds
            metadata["process_timeout_seconds"] = recovery_process_timeout(args.mode, args.setup_budget_seconds)
        if args.replica_query_parallelism is not None:
            metadata[REPLICA_QUERY_PARALLELISM_FIELD] = args.replica_query_parallelism
        if args.standby_cold_read_parallelism is not None:
            metadata[STANDBY_COLD_READ_FIELD] = args.standby_cold_read_parallelism
        if durable_root is not None:
            metadata[durable_volumes.FIELD] = durable_root
        if args.guarded_backup_route:
            metadata[GUARDED_BACKUP_ROUTE_FIELD] = True
        if args.standby_failure_probe_ms is not None:
            metadata[STANDBY_FAILURE_PROBE_FIELD] = args.standby_failure_probe_ms
        (evidence / "build.json").write_text(json.dumps(metadata, indent=2) + "\n")
        return run_case(fixture, evidence, args.mode, sticky_motion_pages=args.sticky_motion_pages,
                        guarded_motion_v2=args.guarded_motion_v2, leader_first=args.leader_first,
                        mmo_round_recovery=args.mmo_round_recovery, btrfs_nocow=args.btrfs_nocow,
                        etcd_native_kv=args.etcd_native_kv, standby_leader_writes=args.standby_leader_writes,
                        compaction_batch_limit=args.etcd_compaction_batch_limit, precise_worker_fault=args.precise_worker_fault,
                        fixture_goarch=metadata["fixture_goarch"], setup_budget_seconds=args.setup_budget_seconds,
                        replica_query_parallelism=args.replica_query_parallelism, durable_volume_root=durable_root,
                        standby_cold_read_parallelism=args.standby_cold_read_parallelism,
                        guarded_backup_route=args.guarded_backup_route,
                        standby_failure_probe_ms=args.standby_failure_probe_ms)


if __name__ == "__main__":
    raise SystemExit(main())
