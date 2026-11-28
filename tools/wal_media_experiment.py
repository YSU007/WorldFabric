#!/usr/bin/env python3
"""Repeat a loopback capacity run while changing only the mounted WAL medium."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import uuid


PYTHON = "python@sha256:9ef1a599f863231c3d91e941389bfdc4a2d6070557243d54df1a4e57015b960e"
ETCD = "quay.io/coreos/etcd:v3.7.1@sha256:3c66a5191d37a11af19f50ad49beed162a988bd1752eabc9fe6b164f7ee443e5"
WAL = "/bench-wal"
BACKEND = "/bench-data"
WAL_BYTES = 2 * 1024**3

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

wal, data = "/bench-wal", "/bench-data"
table = {}
for line in Path("/proc/self/mountinfo").read_text().splitlines():
    left, right = line.split(" - ", 1)
    target = left.split()[4]
    if target in (wal, data):
        table[target] = right.split()[0]
if len(table) != 2 or table[data] == "tmpfs" or (table[wal] == "tmpfs") != (sys.argv[1] == "memory"):
    sys.exit("unexpected benchmark mount layout")
out = {"wal_mount": wal, "backend_mount": data, "wal_fs": table[wal], "backend_fs": table[data],
       "wal_bytes": os.statvfs(wal).f_frsize * os.statvfs(wal).f_blocks,
       "backend_bytes": os.statvfs(data).f_frsize * os.statvfs(data).f_blocks,
       "kernel": platform.release(), "system": platform.system(), "machine": platform.machine(),
       "python_version": platform.python_version(), "gomaxprocs": os.environ["GOMAXPROCS"],
       "etcd_version": subprocess.check_output(["/fixture/bin/etcd", "--version"], text=True).strip()}
Path("/evidence/storage-layout.json").write_text(json.dumps(out, indent=2) + "\\n")
"""

ENTRYPOINT = """python3 -B /fixture/mounts.py "$1"
shift
exec python3 -B /fixture/tools/capacity.py "$@"
"""


def check(command, **kwargs):
    return subprocess.check_output(command, text=True, **kwargs).strip()


def stage_fixture(src, root, etcd, *, extra_commands=None):
    if check(["git", "status", "--porcelain"], cwd=src):
        raise ValueError("a clean Git checkout is required")
    revision = check(["git", "rev-parse", "HEAD"], cwd=src)
    fixture = root / "fixture"
    binary = fixture / "bin"
    binary.mkdir(parents=True)
    shutil.copytree(src / "tools", fixture / "tools", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(etcd, binary / "etcd")
    (fixture / "mounts.py").write_text(MOUNTS)
    wrapper = binary / "go"
    wrapper.write_text(GO_WRAPPER)
    wrapper.chmod(0o700)
    build_env = {"CGO_ENABLED": "0", "GOOS": "linux", "GOARCH": "arm64",
                 "GOMAXPROCS": "4", "GOTOOLCHAIN": "local"}
    env = dict(os.environ, **build_env)
    commands = {"worldd": "./cmd/worldd", "bot": "./cmd/bot"}
    if extra_commands:
        commands.update(extra_commands)
    builds = [["go", "build", "-trimpath", "-o", str(binary / name), package]
              for name, package in commands.items()]
    for argv in builds:
        subprocess.run(argv, cwd=src, env=env, check=True, timeout=90)
    digests = {}
    for command in (*commands, "etcd"):
        with (binary / command).open("rb") as stream:
            digests[command] = hashlib.file_digest(stream, "sha256").hexdigest()
    image_ids = {name: check(["docker", "image", "inspect", "--format", "{{.Id}}", image], timeout=15)
                 for name, image in (("python", PYTHON), ("etcd", ETCD))}
    metadata = {"commit": revision, "sha256": digests, "gomaxprocs": 4,
                "versions": {"go": check(["go", "version"], cwd=src),
                             "docker": check(["docker", "info", "--format",
                                "{{.ServerVersion}} {{.OSType}} {{.Architecture}} {{.OperatingSystem}} {{.KernelVersion}} {{.NCPU}} {{.MemTotal}}"],
                                timeout=20)},
                "images": {"python": PYTHON, "etcd": ETCD, "ids": image_ids}}
    if extra_commands:
        if (check(["git", "rev-parse", "HEAD"], cwd=src) != revision
                or check(["git", "status", "--porcelain"], cwd=src)):
            raise ValueError("the Git checkout changed while staging the fixture")
        metadata["build"] = {"cwd": str(src), "env_overrides": build_env, "commands": builds}
    (root / "build.json").write_text(json.dumps(metadata, indent=2) + "\n")
    return fixture


def run_case(fixture, root, label, mode, *, retention_seconds=None, quota_backend_bytes=None, motion_parallelism=None,
             fused_work_read_budget=None, etcd_max_txn_ops=None, collect_motion_hints=False):
    evidence = root / label
    evidence.mkdir(mode=0o700)
    memory = label.startswith("B")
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
        "--entrypoint", "/bin/sh", PYTHON, "-ec", ENTRYPOINT, "capacity", "memory" if memory else "disk",
    ]
    workers, entities, movers, length, rounds, parallelism = (
        ("4", "512", "32", "20s", "2s", "8") if mode == "pilot"
        else ("8", "5000", "256", "60s" if mode == "formal" else "120s", "5s", "16"))
    bot_timeout = 180
    if mode == "durable-cross-10k":
        entities, movers = "10000", "1000"
        # The process timeout covers serial seeding before the measured window.
        bot_timeout = 240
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
    if retention_seconds is not None:
        args.extend(("--etcd-retention-seconds", str(retention_seconds)))
    if quota_backend_bytes is not None:
        args.extend(("--etcd-quota-backend-bytes", str(quota_backend_bytes)))
    if motion_parallelism is not None:
        args.extend(("--durable-motion-parallelism", str(motion_parallelism)))
    if fused_work_read_budget is not None:
        args.extend(("--fused-work-read-budget", str(fused_work_read_budget)))
    if etcd_max_txn_ops is not None:
        args.extend(("--etcd-max-txn-ops", str(etcd_max_txn_ops)))
    if collect_motion_hints:
        args.append("--durable-collect-motion-hints")
    (evidence / "command.json").write_text(json.dumps([*command, *args], indent=2) + "\n")
    try:
        for name in volumes:
            if check(["docker", "volume", "create", "--label", f"dwe.wal-fixture={token}", name], timeout=20) != name:
                raise ValueError("unexpected test volume identity")
            allocated.append(name)
        print(f"{label} started ({'tmpfs' if memory else 'volume'})", flush=True)
        with (evidence / "capacity.log").open("w") as log:
            try:
                result = subprocess.run([*command, *args], stdout=log, stderr=subprocess.STDOUT, timeout=bot_timeout + 80)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                subprocess.run(["docker", "rm", "-f", token], capture_output=True, timeout=20)
                raise
        (evidence / "capacity.exit").write_text(str(result.returncode) + "\n")
        print(f"{label} exited {result.returncode}", flush=True)
        report = evidence / "capacity" / f"mmo-{workers}" / "report.json"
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
    parser.add_argument("--mode", choices=("pilot", "formal", "durable-cross", "durable-hotspot", "durable-cross-10k"),
                        required=True)
    parser.add_argument("--etcd-retention-seconds", type=int, help="periodic history retention for every voter")
    parser.add_argument("--etcd-quota-backend-bytes", type=int, help="storage quota for each disposable voter")
    parser.add_argument("--etcd-max-txn-ops", type=int, choices=range(128, 257), metavar="128–256",
                        help="maximum operations per transaction for each disposable voter")
    parser.add_argument("--fused-work-read-budget", type=int, choices=range(96, 193), metavar="96–192",
                        help="maximum operations in the fused Tick read")
    parser.add_argument("--durable-collect-motion-hints", action="store_true",
                        help="retain acknowledged rows across all motion batches in a Tick")
    parser.add_argument("--durable-motion-parallelism", type=int, choices=range(1, 5), metavar="1–4",
                        help="maximum concurrent disjoint durable motion batches per Tick (default serial)")
    args = parser.parse_args()
    if args.etcd_retention_seconds is not None and args.etcd_retention_seconds <= 0:
        parser.error("--etcd-retention-seconds must be positive")
    if args.etcd_quota_backend_bytes is not None and args.etcd_quota_backend_bytes <= 0:
        parser.error("--etcd-quota-backend-bytes must be positive")
    root = args.output.resolve()
    root.mkdir(mode=0o700)
    fixture = stage_fixture(args.source.resolve(), root, args.etcd.resolve(strict=True))
    labels = {"pilot": ("A1", "B1"), "formal": ("A1", "B1", "B2", "A2"),
              "durable-cross": ("A1",), "durable-hotspot": ("A1",), "durable-cross-10k": ("A1",)}
    for label in labels[args.mode]:
        run_case(fixture, root, label, args.mode, retention_seconds=args.etcd_retention_seconds,
                 quota_backend_bytes=args.etcd_quota_backend_bytes, motion_parallelism=args.durable_motion_parallelism,
                 fused_work_read_budget=args.fused_work_read_budget, etcd_max_txn_ops=args.etcd_max_txn_ops,
                 collect_motion_hints=args.durable_collect_motion_hints)


if __name__ == "__main__":
    main()
