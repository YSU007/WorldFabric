#!/usr/bin/env python3
"""Re-run an archived 100k/600s fixed-offer MMO arm on native Darwin APFS."""

import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import stat
import subprocess
import sys


NAME = "mmo-20hz-8"
EXPECTED = {
    "--scenarios": "mmo", "--workers": "8", "--etcd-members": "3",
    "--entities": "100000", "--movers": "5000", "--observers": "5000",
    "--world-size": "4096", "--chunk-size": "16", "--mmo-distribution": "walk", "--seed": "42",
    "--duration": "600s", "--round-interval": "5s", "--max-bot-start-lag-ms": "250",
    "--tick-hz": "20", "--min-worker-tick-hz": "18", "--tick-sample-ms": "250",
    "--parallelism": "256", "--aoi-limit": "512", "--timeout": "3000",
    "--etcd-retention-seconds": "30", "--etcd-quota-backend-bytes": "6442450944",
    "--etcd-sample-ms": "2000", "--process-sample-ms": "2000",
}
NATIVE_ETCD = {"etcd Version": "3.7.1", "Git SHA": "5e7fd0de9", "Go OS/Arch": "darwin/arm64"}
GO_WRAPPER = """#!/usr/bin/env python3
from pathlib import Path
import shutil
import sys

args = sys.argv[1:]
if len(args) != 5 or args[:3] != ["build", "-trimpath", "-o"] or args[4] not in ("./cmd/worldd", "./cmd/bot"):
    sys.exit("unexpected prebuilt capacity compiler invocation")
shutil.copy2(Path(__file__).parent / Path(args[4]).name, args[3])
"""


def read(path):
    return json.loads(path.read_text())


def dump(path, value):
    path.write_text(json.dumps(value, indent=2, default=str) + "\n")


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def check(command, **options):
    return subprocess.check_output(command, text=True, timeout=15, **options).strip()


def flag(argv, name):
    if argv.count(name) != 1:
        raise ValueError(f"expected exactly one {name} option")
    return argv[argv.index(name) + 1]


def read_offer(command):
    if command[:2] != ["docker", "run"] or command.count("capacity") != 1:
        raise ValueError("expected the original Linux capacity command")
    treatment, *offer = command[command.index("capacity") + 1:]
    if treatment not in ("disk", "disk-btrfs-nocow"):
        raise ValueError("expected a persistent Linux reference")
    for name, expected in EXPECTED.items():
        if flag(offer, name) != expected:
            raise ValueError(f"reference offer differs at {name}")
    if "--batch-aoi" not in offer or "--linux-io-sample-ms" in offer:
        raise ValueError("expected batched AOI and a cross-platform reference sampler")
    if (flag(offer, "--output"), flag(offer, "--etcd-wal-root")) != ("/evidence/capacity", "/bench-wal"):
        raise ValueError("unexpected reference capacity/WAL paths")
    return offer


def native_offer(offer, output):
    argv = offer.copy()
    argv[argv.index("--output") + 1] = str(output / "capacity")
    argv[argv.index("--etcd-wal-root") + 1] = str(output / "wal-root")
    return argv


def device(path):
    row = check(["/bin/df", "-P", str(path)]).splitlines()[-1].split(None, 5)
    if len(row) != 6:
        raise ValueError(f"could not find the filesystem for {path}")
    filesystem, _, _, _, _, mount = row
    label = f"{filesystem} on {mount} ("
    matches = [line for line in check(["/sbin/mount"]).splitlines() if line.startswith(label)]
    if len(matches) != 1 or not re.fullmatch(r"/dev/disk\d+(?:s\d+)+", filesystem):
        raise ValueError(f"expected a native APFS block device for {path}")
    options = matches[0][len(label):-1].split(", ")
    if not matches[0].endswith(")") or options[0] != "apfs" or "local" not in options or "read-only" in options:
        raise ValueError(f"expected writable local APFS for {path}")
    return {"device": filesystem, "mountpoint": mount, "mount_options": options, "st_dev": path.stat().st_dev}


def file_info(path):
    info = path.stat()
    if path.is_symlink() or not stat.S_ISREG(info.st_mode) or info.st_size <= 0:
        raise ValueError(f"expected a physical nonempty etcd file at {path}")
    return {"path": str(path), "st_dev": info.st_dev, "inode": info.st_ino, "size": info.st_size}


def record_storage(output, data_dir, wal_dir, dest):
    layout = read(dest / "etcd-layout.json")
    backend, wal = device(data_dir), device(wal_dir)
    members = {}
    for row in layout["configured_members"]:
        name = row["name"]
        wal_path = wal_dir / name
        journals = [file_info(path) for path in sorted(wal_path.glob("*.wal"))]
        if not journals:
            raise ValueError(f"{name} did not create a native WAL")
        members[name] = {"db": file_info(data_dir / name / "member" / "snap" / "db"), "journals": journals}
    dump(output / "storage-layout.json", {
        "system": platform.system(), "machine": platform.machine(), "kernel": platform.release(),
        "backend": backend, "wal": wal, "members": members,
    })


def run_capacity(source, output, offer):
    # Invoke the unchanged capacity.py entry point. Inspect files once after
    # etcd readiness, before workers or the Bot begin the workload.
    sys.path.insert(0, str(source / "tools"))
    import capacity
    import capacity_resources
    from darwin_process_metrics import process_metrics as darwin_process_metrics

    start_etcd = capacity.start_etcd
    process_metrics = capacity_resources.process_metrics

    def inspect(services, binary, data_dir, dest, clients, peers, **options):
        endpoints = start_etcd(services, binary, data_dir, dest, clients, peers, **options)
        record_storage(output, data_dir, options["wal_dir"], dest)
        return endpoints

    def sample_processes(targets):
        try:
            return process_metrics(targets)
        except PermissionError as error:
            if error.errno not in (errno.EPERM, errno.EACCES):
                raise
            return darwin_process_metrics(targets)

    capacity.start_etcd = inspect
    capacity_resources.process_metrics = sample_processes
    sys.argv = [str(source / "tools" / "capacity.py"), *offer]
    capacity.main()
    return 0


def stage(source, etcd, root, reference_build):
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise ValueError("native capacity requires Darwin arm64")
    commit = check(["git", "rev-parse", "HEAD"], cwd=source)
    if commit != reference_build["commit"] or check(["git", "status", "--porcelain"], cwd=source):
        raise ValueError("capacity source is dirty or differs from the reference commit")
    bin_dir = root / "fixture" / "bin"
    bin_dir.mkdir(parents=True)
    shutil.copytree(source / "tools", bin_dir.parent / "tools", ignore=shutil.ignore_patterns("__pycache__"))
    shutil.copy2(etcd, bin_dir / "etcd")
    etcd_version = dict(line.split(": ", 1) for line in check([str(bin_dir / "etcd"), "--version"]).splitlines()
                        if ": " in line)
    if any(etcd_version.get(key) != value for key, value in NATIVE_ETCD.items()):
        raise ValueError("etcd binary must be native Darwin/arm64 release 3.7.1")
    help_text = subprocess.check_output([str(bin_dir / "etcd"), "--help"], text=True, stderr=subprocess.STDOUT, timeout=15)
    if "--unsafe-no-fsync 'false'" not in help_text:
        raise ValueError("etcd release does not document fsync as the default")
    (root / "etcd-help.txt").write_text(help_text)
    go = shutil.which("go")
    if not go:
        raise ValueError("Go compiler is absent from PATH")
    compiler = check([go, "version"], cwd=source)
    if compiler != reference_build["versions"]["go"]:
        raise ValueError("native Go compiler differs from the reference build")
    build_env = {"CGO_ENABLED": "0", "GOOS": "darwin", "GOARCH": "arm64", "GOMAXPROCS": "4",
                 "GOTOOLCHAIN": "local", "GOFLAGS": ""}
    for name in ("worldd", "bot"):
        subprocess.run([go, "build", "-trimpath", "-o", str(bin_dir / name), f"./cmd/{name}"],
                       cwd=source, env={**os.environ, **build_env}, check=True, timeout=120)
    if (check(["git", "rev-parse", "HEAD"], cwd=source) != commit or
            check(["git", "status", "--porcelain"], cwd=source)):
        raise ValueError("capacity source changed during the build")
    wrapper = bin_dir / "go"
    wrapper.write_text(GO_WRAPPER)
    wrapper.chmod(0o700)
    return {
        "commit": commit, "fixture_goarch": "arm64", "fixture_goos": "darwin", "gomaxprocs": 4,
        "versions": {"go": compiler, "etcd": etcd_version, "python": platform.python_version()},
        "sha256": {name: sha(bin_dir / name) for name in ("worldd", "bot", "etcd", "go")},
        "capacity_source_sha256": sha(bin_dir.parent / "tools" / "capacity.py"), "build_env": build_env,
    }


def check_storage(output, launch, argv, layout, membership, build):
    from verify_wal_media import require

    _, byte_flag, script, entry, fixture, evidence_dir, *command_offer = launch
    require(byte_flag == "-B" and Path(script).name == "capacity_native.py" and entry == "_capacity" and
            command_offer == argv, "native launch differs from the declared fixed offer")
    dest = Path(flag(argv, "--output"))
    require(Path(evidence_dir) == dest.parent and Path(fixture) == dest.parent.parent / "fixture",
            "native workload escaped the isolated evidence directory")
    data_root = dest.parent / "backend-root"
    wal_root = Path(flag(argv, "--etcd-wal-root"))
    require(layout["wal_root"] == str(wal_root) and
            layout["auto_compaction"] == {"mode": "periodic", "retention_seconds": 30} and
            layout["quota_backend_bytes"] == 6 * 1024**3, "native cluster storage configuration differs")
    launch_env = read(output / "launch-environment.json")
    require(launch_env == {"TMPDIR": str(data_root), "GOMAXPROCS": "4", "ETCD_overrides": []},
            "native launch inherited unplanned durability or CPU options")
    expected_cleanup = [str(data_root), str(wal_root)]
    require(read(output / "cleaned-storage.json") == expected_cleanup, "native temporary storage cleanup is missing")
    evidence = read(output / "storage-layout.json")
    require(evidence["system"] == "Darwin" and evidence["machine"] == "arm64", "native storage evidence is not Darwin arm64")
    for medium in (evidence["backend"], evidence["wal"]):
        require(medium["mount_options"][0] == "apfs" and "local" in medium["mount_options"] and
                "read-only" not in medium["mount_options"] and re.fullmatch(r"/dev/disk\d+(?:s\d+)+", medium["device"]),
                "native evidence is missing a writable local APFS filesystem")
    require(evidence["members"].keys() == membership["members"].keys(), "native APFS samples do not cover every member")
    file_ids = set()
    for member in layout["configured_members"]:
        name = member["name"]
        details = membership["members"][name]
        inspected = evidence["members"][name]
        data, wal = Path(details["data_dir"]), Path(details["wal_dir"])
        require(data.name == wal.name == name and data.parent.parent == data_root and wal.parent.parent == wal_root and
                all(member[key].startswith("http://127.0.0.1:") for key in ("client", "peer")),
                f"{name} did not use independent native storage and loopback")
        require(details["etcd_version"] == NATIVE_ETCD["etcd Version"] and details["etcd_git_sha"] == NATIVE_ETCD["Git SHA"],
                f"{name} etcd release differs from the pin")
        capacity = output / "capacity" / "mmo-8"
        server_log = capacity / f"etcd-{name}.log"
        rows = [json.loads(line) for line in server_log.read_text().splitlines() if line.startswith("{")]
        launches = [row["args"] for row in rows if row["msg"] == "Running: "]
        require(len(launches) == 1 and
                Path(launches[0][0]) == dest.parent.parent / "fixture" / "bin" / "etcd" and
                flag(launches[0], "--auto-compaction-mode") == "periodic" and
                flag(launches[0], "--auto-compaction-retention") == "30s" and
                flag(launches[0], "--quota-backend-bytes") == "6442450944" and
                not any("environment variable" in row["msg"] for row in rows),
                f"{name} actual storage launch differs from its recorded configuration")
        database = inspected["db"]
        journals = inspected["journals"]
        require(Path(database["path"]) == data / "member" / "snap" / "db" and
                database["st_dev"] == evidence["backend"]["st_dev"] and journals and
                all(Path(j["path"]).parent == wal and Path(j["path"]).suffix == ".wal" and j["st_dev"] == evidence["wal"]["st_dev"]
                    for j in journals), f"{name} physical backend/WAL samples differ from launch")
        for physical in [database, *journals]:
            inode = (physical["st_dev"], physical["inode"])
            require(physical["size"] > 0 and inode[1] > 0 and inode not in file_ids,
                    f"{name} missing, empty, or shared native storage file")
            file_ids.add(inode)
    resource = read(output / "capacity" / "mmo-8" / "resource-observation.json")
    require((resource["host"]["system"], resource["host"]["machine"]) == ("Darwin", "arm64"),
            "resource sampler host differs from the native arm")
    require(build["gomaxprocs"] == 4, "native build differs from the declared fixture process limit")
    return evidence


def verify(root):
    import capacity_scaling
    import verify_wal_media
    import workload_schedule

    arm = {"profile": "mmo", "workers": 8, "tick_hz": 20, "duration_seconds": 600, "round_seconds": 5}
    result = {"fixture": "single-native-darwin-arm64-apfs", "trials": {}}
    try:
        build = read(root / "build.json")
        reference_build = read(root / "reference-build.json")
        reference = read_offer(read(root / "reference-command.json"))
        launch = read(root / NAME / "command.json")
        arm["argv"] = native_offer(reference, Path(flag(launch, "--output")).parent)
        if (build["commit"] != reference_build["commit"] or build["versions"]["go"] != reference_build["versions"]["go"] or
                set(build["sha256"]) != {"worldd", "bot", "etcd", "go"} or
                any(sha(root / "fixture" / "bin" / name) != expected for name, expected in build["sha256"].items()) or
                sha(root / "fixture" / "tools" / "capacity.py") != build["capacity_source_sha256"] or
                "--unsafe-no-fsync 'false'" not in (root / "etcd-help.txt").read_text()):
            raise ValueError("native binaries, compiler, commit, or fsync-default evidence differs")
        result["plan"] = {"fixture": result["fixture"], "arms": {NAME: arm}}
        result["build"] = build
        trial = capacity_scaling.verify_arm(root, NAME, arm, build, verify_wal_media, workload_schedule,
                                           fixture_os="darwin",
                                           check_storage=lambda *args: check_storage(*args, build=build))
        trial["sha256"].update({
            name: sha(root / name) for name in ("reference-command.json", "reference-build.json", "build.json", "etcd-help.txt")
        })
        native_case = root / NAME
        paths = [native_case / filename for filename in ("launch-environment.json", "cleaned-storage.json", "capacity.exit")]
        paths.extend((native_case / "capacity" / "mmo-8").glob("etcd-capacity-*.log"))
        for path in paths:
            trial["sha256"][path.name] = sha(path)
    except (ArithmeticError, KeyError, IndexError, OSError, TypeError, ValueError) as err:
        trial = {"passed": False, "issues": [str(err)]}
    result["trials"][NAME] = trial
    dump(root / "matrix-verified.json", result)
    print(f"{NAME}: {'passed' if trial['passed'] else 'failed'} "
          f"{{slowest_hz={trial.get('slowest_worker_hz')}, issues={trial['issues']}}}", flush=True)
    return int(not trial["passed"])


def run(args):
    root, source, reference = args.output.resolve(), args.source.resolve(strict=True), args.reference.resolve(strict=True)
    offer = read_offer(read(reference))
    reference_build = reference.parent.parent / "build.json"
    root.mkdir(mode=0o700)
    shutil.copy2(reference, root / "reference-command.json")
    shutil.copy2(reference_build, root / "reference-build.json")
    dump(root / "build.json", stage(source, args.etcd.resolve(strict=True), root, read(reference_build)))
    output = root / NAME
    output.mkdir(mode=0o700)
    data, wal = output / "backend-root", output / "wal-root"
    data.mkdir(mode=0o700)
    wal.mkdir(mode=0o700)
    device(data)
    device(wal)
    argv = [sys.executable, "-B", str(Path(__file__).resolve()), "_capacity", str(root / "fixture"),
            str(output), *native_offer(offer, output)]
    dump(output / "command.json", argv)
    excluded = {"GOPROXY", "GOFLAGS", "PYTHONPATH", "PYTHONHOME", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}
    env = {key: value for key, value in os.environ.items() if not key.startswith("ETCD_") and key.upper() not in excluded}
    env.update(TMPDIR=str(data), GOMAXPROCS="4", PATH=f"{root / 'fixture' / 'bin'}:{env['PATH']}",
               PYTHONDONTWRITEBYTECODE="1", NO_PROXY="127.0.0.1,localhost")
    dump(output / "launch-environment.json", {"TMPDIR": str(data), "GOMAXPROCS": "4", "ETCD_overrides": []})
    with (output / "capacity.log").open("w") as log:
        child = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
        try:
            status = child.wait(timeout=int(flag(offer, "--timeout")) + 80)
        except (KeyboardInterrupt, subprocess.TimeoutExpired):
            os.killpg(child.pid, signal.SIGTERM)
            child.wait(timeout=10)
            raise
    (output / "capacity.exit").write_text(f"{status}\n")
    data.rmdir()
    wal.rmdir()
    dump(output / "cleaned-storage.json", [str(data), str(wal)])
    return verify(root)


def main(argv):
    if argv[:1] == ["_capacity"]:
        return run_capacity(Path(argv[1]), Path(argv[2]), argv[3:])
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="action")
    runner = commands.add_parser("run", help="build and run the archived offer")
    runner.add_argument("--source", type=Path, required=True)
    runner.add_argument("--reference", type=Path, required=True, help="archived Linux arm's command.json")
    runner.add_argument("--etcd", type=Path, required=True, help="native Darwin arm64 etcd 3.7.1 executable")
    runner.add_argument("--output", type=Path, required=True, help="new evidence directory")
    verifier = commands.add_parser("verify", help="verify preserved native evidence")
    verifier.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.action == "verify":
        return verify(args.output.resolve(strict=True))
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
