#!/usr/bin/env python3
"""Run and verify a fixed durable MMO offer on a native Windows NTFS host."""

import argparse
import csv
import ctypes
from functools import partial
from hashlib import file_digest
import json
import os
from pathlib import Path, PureWindowsPath
import platform
import re
import shutil
import stat
import struct
import subprocess
import sys
import tempfile
import zipfile

# The official Windows embeddable package initializes sys.path from its
# ._pth file and leaves out the script directory.
sys.path.insert(0, str(Path(__file__).resolve().parent))

import capacity
import capacity_scaling as scaling
import etcd_compaction
from metrics_http import COUNTS_FIELD, connection_counts
import verify_wal_media as wal
import wal_media_experiment as offers
import windows_storage_placement as placement
import workload_schedule as schedules


COMMIT = "bdd4b3bf372a90ae5637b3e575fbf9ffc9b64e15"
GUARD_HINTS16K_BOT_COMMIT = "78b0793e40205ce2f96eb0ec6789c062f1a32f07"
GUARD_HINTS16K_BOT_SHA256 = "20df7a19982be198e0abdb9a03915ba9eb0d93b1a2d29d46330b755e8f44b0d4"
WINDOWS_GUARD_HINTS16K_BOT_SHA256 = "85badeccb7bad7acf65410153ff96519ceff521957ec0d6b96ce218463d0bd1b"
KV_COMMIT = "47f928e1e4845b405d415ee58e686bb082edf8bf"
KV_BUILD_RECEIPT = "native-kv-build.json"
KV_BUILD_FLAGS = ["-mod=readonly", "-modfile=etcdgrpc.mod", "-tags=etcdgrpc"]
MODES = ("smoke", "formal", "formal-10k")
T_EDGE_MODES = ("smoke-t-edges", "formal-10k-t-edges")
FIXTURE = "single-native-windows-amd64-ntfs"
SPLIT_FIXTURE = "single-native-windows-amd64-ntfs-backend-i-wal-c"
ETCD_ZIP = "etcd-v3.7.1-windows-amd64.zip"
ETCD_SHA256 = "228d600d103e0f48715687c768de8dcaeacb19eef2006261160a9a677e36cc59"
ETCD_VERSION = {"etcd Version": "3.7.1", "Git SHA": "5e7fd0d", "Go OS/Arch": "windows/amd64"}
BINARIES = ("worldd", "bot", "etcd")
EVIDENCE_TOOLS = (
    "capacity_windows_native.py", "capacity.py", "capacity_resources.py", "capacity_scaling.py",
    "verify_wal_media.py", "windows_process_metrics.py", "wal_media_experiment.py",
    "workload_schedule.py", "worker_cadence.py", "worker_profile.py", "etcd_compaction.py",
    "linux_io.py", "motion_policy.py", "windows_storage_placement.py", "metrics_http.py", "split_bot.py",
)


def sha(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def write(path, payload):
    with path.open("x", encoding="utf-8") as stream:
        json.dump(payload, stream, indent=2, default=str)
        stream.write("\n")


def plan(mode, output, *, worker_group=False, persistent_samplers=False, storage_on_i=False, wal_on_h=False,
         etcd_native_kv=False, compaction_sleep_5ms=False):
    t_edges = mode in T_EDGE_MODES
    wal.require(mode in MODES or t_edges, "unknown Windows MMO capacity mode")
    if t_edges:
        wal.require(worker_group and persistent_samplers, "T edges require the two-host persistent fixture")
    external_wal = storage_on_i or wal_on_h
    wal.require(not (storage_on_i and wal_on_h), "choose a single external WAL placement")
    wal.require(not external_wal or t_edges, "external WAL storage requires a T-edge mode")
    wal.require(not etcd_native_kv or (wal_on_h and t_edges), "native etcd KV requires the H-WAL T-edge fixture")
    wal.require(not compaction_sleep_5ms or (wal_on_h and t_edges),
                "5 ms compaction sleep requires the H-WAL T-edge fixture")
    parser = argparse.ArgumentParser()
    scaling.offer_arguments(parser)
    options = """
        --profiles mmo --workers 8 --tick-hz 20 --mmo-seconds 600
        --mmo-setup-budget-seconds 2400 --mmo-distribution walk
        --mmo-entities 100000 --mmo-movers 5000 --mmo-observers 5000
        --mmo-parallelism 256 --mmo-motion-storage guarded-v2 --mmo-marker-watch
        --mmo-work-cache-rows 16384 --mmo-large-page-guard-batch --mmo-sparse-projection
        --mmo-wide-pages --mmo-scalar-cold-inventory --mmo-roster-stamp --mmo-roster-watch-floor
        --mmo-leader-write --mmo-ack-roster-stamp --mmo-sharded-cold-roster
        --mmo-compact-velocity-receipts --mmo-lossless-motion-pages --mmo-cold-velocity-batch
        --mmo-cold-guard-rebase --mmo-guarded-stop-batch --mmo-guarded-overlay-prune
        --mmo-guarded-velocity-precheck --mmo-guarded-velocity-plan-reuse
        --mmo-tick-velocity-limit 28 --mmo-worker-tick-catchup --etcd-compaction-batch-limit 1500
    """
    settings = parser.parse_args(["--source", ".", *options.split()])
    if mode in ("smoke", "smoke-t-edges"):
        settings.workers = [8 if worker_group else 2]
        settings.mmo_seconds = 15
        settings.mmo_setup_budget_seconds = 75
        settings.mmo_entities = 128
        settings.mmo_movers = settings.mmo_observers = 16
        settings.mmo_parallelism = 4
        settings.etcd_compaction_batch_limit = None
    elif mode in ("formal-10k", "formal-10k-t-edges"):
        settings.mmo_movers = settings.mmo_observers = 10_000
        settings.mmo_sampled_page_guard_budget = True
    name, arm = next(iter(scaling.make_plan(settings, offers)["arms"].items()))
    argv = arm["argv"]
    if t_edges:
        suffix = etcd_compaction.capacity_args(arm.get("compaction_tuning", {}))
        index = len(argv) - len(suffix)
        wal.require(argv[index:] == suffix, "missing fixed compaction suffix")
        argv.insert(index, "--mmo-t-edge-layout")
        if etcd_native_kv:
            argv.insert(index + 1, "--etcd-native-kv")
        if compaction_sleep_5ms:
            batch = 1500 if mode == "formal-10k-t-edges" else None
            wal.require(arm.get("compaction_tuning", {}) == etcd_compaction.tuning(batch_limit=batch),
                        "5 ms compaction sleep changed the control's batch setting")
            arm["compaction_tuning"] = etcd_compaction.tuning(batch_limit=batch, sleep_ms=5)
            arm["compaction_sleep_5ms"] = True
            argv.extend(etcd_compaction.capacity_args(arm["compaction_tuning"])[len(suffix):])
    if persistent_samplers:
        wal.require(worker_group, "persistent native samplers require the explicit two-host fixture")
        argv.append("--persistent-samplers")
        arm["persistent_samplers"] = True
    argv[argv.index("--output") + 1] = str(output / name / "capacity")
    wal_root = placement.i_storage_roots(output, wal_on_h=wal_on_h)[1] if external_wal else output / name / "wal-root"
    argv[argv.index("--etcd-wal-root") + 1] = str(wal_root)
    return name, arm


def validate_tagged_kv(image):
    fields = (b"build\t-tags=etcdgrpc\n", b"build\t-trimpath=true\n",
              b"dep\tgo.etcd.io/etcd/api/v3\t", b"dep\tgoogle.golang.org/grpc\t")
    wal.require(all(field in image for field in fields), "Worker does not contain the tagged native etcd dependencies")


def native_kv_build(receipt_path, worker, platform_arch):
    wal.require(receipt_path.stat().st_size <= 4096, "native KV build receipt exceeds its size bound")
    receipt = wal.read(receipt_path)
    wal.require(receipt.keys() == {"commit", "worldd_build_flags", "worldd_sha256"} and
                receipt["commit"] == KV_COMMIT and receipt["worldd_build_flags"] == KV_BUILD_FLAGS,
                "native KV build receipt differs from the pinned source and build flags")
    checksums = receipt["worldd_sha256"]
    wal.require(checksums.keys() == {"darwin/arm64", "windows/amd64"} and
                all(isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) for value in checksums.values()) and
                checksums[platform_arch] == sha(worker), "native KV build receipt differs from the Worker binary")
    return {"worldd_commit": receipt["commit"], "worldd_build_flags": receipt["worldd_build_flags"],
            "native_kv_build_sha256": sha(receipt_path)}


def executable(path, *, command=None, etcd_native_kv=False, windows_bot_guard_hints16k=False):
    with path.open("rb") as stream:
        header = stream.read(64)
        wal.require(len(header) == 64 and header.startswith(b"MZ"), f"{path.name} is not PE")
        stream.seek(struct.unpack_from("<I", header, 60)[0])
        signature = stream.read(6)
        wal.require(signature == b"PE\0\0\x64\x86", f"{path.name} is not Windows amd64")
        if command:
            stream.seek(0)
            wal.require(0 < path.stat().st_size <= 100 * 1024**2, f"{path.name} exceeds the binary size bound")
            image = stream.read()
            revision = KV_COMMIT if command == "worldd" and etcd_native_kv else COMMIT
            windows_hints = command == "bot" and windows_bot_guard_hints16k
            if windows_hints:
                revision = GUARD_HINTS16K_BOT_COMMIT
                wal.require(sha(path) == WINDOWS_GUARD_HINTS16K_BOT_SHA256,
                            "Windows Bot does not match the pinned 16K executable hash")
            fields = [
                f"path\tdistributed_world_engine/cmd/{command}\n",
                "build\tGOOS=windows\n", "build\tGOARCH=amd64\n", "build\tCGO_ENABLED=0\n",
                f"build\tvcs.revision={revision}\n", "build\tvcs.modified=false\n",
            ]
            if windows_hints:
                fields.extend(("build\tGOAMD64=v1\n", "build\t-trimpath=true\n"))
            wal.require(all(field.encode() in image for field in fields) and b"go1.27.1" in image,
                        f"{path.name} does not identify the qualified clean Go build")
            if command == "worldd" and etcd_native_kv:
                validate_tagged_kv(image)


def windows_volume(path):
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetDriveTypeW.argtypes = (wintypes.LPCWSTR,)
    kernel.GetVolumeInformationW.argtypes = (
        wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD), ctypes.POINTER(wintypes.DWORD), wintypes.LPWSTR, wintypes.DWORD,
    )
    filesystem = ctypes.create_unicode_buffer(32)
    serial = wintypes.DWORD()
    wal.require(bool(re.fullmatch(r"[A-Za-z]:\\", path.anchor)) and kernel.GetDriveTypeW(path.anchor) == 3,
                f"expected a local fixed drive for {path}")
    if not kernel.GetVolumeInformationW(path.anchor, None, 0, ctypes.byref(serial), None, None,
                                        filesystem, len(filesystem)):
        raise ctypes.WinError(ctypes.get_last_error())
    wal.require(filesystem.value == "NTFS", f"expected NTFS for {path}")
    return {"drive": path.drive, "filesystem": filesystem.value, "serial": serial.value, "device": path.stat().st_dev}


def image_file(path, *, strict_placement=False):
    info = path.stat()
    wal.require(not path.is_symlink() and stat.S_ISREG(info.st_mode) and info.st_ino > 0 and info.st_size > 0,
                f"expected nonempty physical file {path}")
    if strict_placement:
        wal.require(not path.lstat().st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT and
                    path.resolve(strict=True) == path, f"expected a physical non-reparse file at {path}")
    return {"path": str(path), "device": info.st_dev, "inode": info.st_ino, "size": info.st_size}


def observe_storage(output, data, journals, dest, *, filename="storage-layout.json", inventory=None):
    strict_placement = inventory is not None
    if strict_placement:
        placement.require_real_directory(data)
        placement.require_real_directory(journals)
    layout = wal.read(dest / "etcd-layout.json")
    members = {}
    for row in layout["configured_members"]:
        name = row["name"]
        members[name] = {
            "db": image_file(data / name / "member" / "snap" / "db", strict_placement=strict_placement),
            "wal": [image_file(path, strict_placement=strict_placement)
                    for path in sorted((journals / name).glob("*.wal"))],
        }
    evidence = {
        "system": platform.system(), "machine": platform.machine(), "release": platform.release(),
        "backend": windows_volume(data), "wal": windows_volume(journals), "members": members,
    }
    if strict_placement:
        evidence["placement"] = inventory
    write(output / filename, evidence)


def etcd_archive_member(source):
    members = [item for item in source.infolist()
               if not item.is_dir() and item.filename.rsplit("/", 1)[-1] == "etcd.exe"]
    wal.require(len(members) == 1, "pinned distribution does not contain exactly one etcd.exe")
    return members[0]


def stage(root, worldd, bot, archive, *, etcd_native_kv=False, windows_bot_guard_hints16k=False):
    bin_dir = root / "bin"
    bin_dir.mkdir()
    for name, source in (("worldd", worldd), ("bot", bot)):
        target = bin_dir / f"{name}.exe"
        shutil.copyfile(source, target)
        executable(target, command=name, etcd_native_kv=etcd_native_kv,
                   windows_bot_guard_hints16k=windows_bot_guard_hints16k)
    if etcd_native_kv:
        receipt = root / KV_BUILD_RECEIPT
        shutil.copyfile(worldd.with_name(KV_BUILD_RECEIPT), receipt)
        kv = native_kv_build(receipt, bin_dir / "worldd.exe", "windows/amd64")
    else:
        kv = {}
    wal.require(sha(archive) == ETCD_SHA256, "official etcd ZIP SHA-256 differs")
    retained = root / ETCD_ZIP
    shutil.copyfile(archive, retained)
    wal.require(sha(retained) == ETCD_SHA256, "staged official etcd ZIP differs")
    target = bin_dir / "etcd.exe"
    with zipfile.ZipFile(retained) as source:
        member = etcd_archive_member(source)
        wal.require(0 < member.file_size <= 100 * 1024**2, "etcd executable exceeds the size bound")
        with source.open(member) as stream, target.open("xb") as out:
            shutil.copyfileobj(stream, out)
    executable(target)
    version_output = subprocess.check_output([str(target), "--version"], text=True, timeout=10)
    version = dict(row.split(": ", 1) for row in version_output.splitlines() if ": " in row)
    wal.require(all(version.get(key) == expected for key, expected in ETCD_VERSION.items()),
                "wrong Windows etcd release")
    help_text = subprocess.run([str(target), "--help"], check=True, text=True, stderr=subprocess.STDOUT,
                               stdout=subprocess.PIPE, timeout=10).stdout
    wal.require("--unsafe-no-fsync 'false'" in help_text, "etcd fsync default is unverified")
    (root / "etcd-help.txt").write_text(help_text, encoding="utf-8")
    return {"commit": COMMIT, **kv, "fixture_goarch": "amd64", "fixture_goos": "windows", "python": platform.python_version(),
            **({"windows_bot_commit": GUARD_HINTS16K_BOT_COMMIT} if windows_bot_guard_hints16k else {}),
            "sha256": {name: sha(bin_dir / f"{name}.exe") for name in BINARIES},
            "tools": {name: sha(Path(__file__).with_name(name)) for name in EVIDENCE_TOOLS}}


def clean_environment(data):
    excluded = {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "GODEBUG", "GOMEMLIMIT", "GOGC"}
    for key in list(os.environ):
        if key.upper().startswith("ETCD_") or key.upper() in excluded:
            del os.environ[key]
    for key in ("TEMP", "TMP", "TMPDIR"):
        os.environ[key] = str(data)
    tempfile.tempdir = str(data)
    os.environ.update(GOMAXPROCS="4", NO_PROXY="127.0.0.1,localhost")
    return {"backend_root": str(data), "gomaxprocs": "4", "etcd_overrides": []}


def private_output(root):
    system32 = Path(os.environ["SystemRoot"]) / "System32"
    whoami = subprocess.check_output([str(system32 / "whoami.exe"), "/user", "/fo", "csv", "/nh"],
                                     text=True, errors="replace", timeout=10).strip()
    _, sid = next(csv.reader([whoami]))
    wal.require(bool(re.fullmatch(r"S-1-(?:\d+-)+\d+", sid)), "could not identify the current Windows account")
    root.mkdir()
    try:
        subprocess.run([str(system32 / "icacls.exe"), str(root), "/inheritance:r", "/grant:r", f"*{sid}:(OI)(CI)F"],
                       check=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        root.rmdir()
        raise
    return sid


def observe_placement(disks, output, backend, sid, *, journals=None):
    placement.require_real_directory(output)
    placement.require_real_directory(backend)
    volumes = {"C:": windows_volume(output), "I:": windows_volume(backend)}
    if journals is not None:
        placement.require_real_directory(journals)
        wal_volume = windows_volume(journals)
        drive = journals.drive.upper()
        if drive == "H:":
            volumes[drive] = wal_volume
            wal.require(len({volume["device"] for volume in volumes.values()}) == 3,
                        "H: WAL, I: backend and C: output must use different devices")
        else:
            wal.require(drive == "I:" and wal_volume == volumes["I:"],
                        "WAL root did not resolve to the same physical I:/ volume as the backend")
    for drive in volumes:
        wal.require(volumes[drive] == windows_volume(Path(drive + "\\")),
                    f"test directory did not resolve to the verified {drive} physical volume")
    if journals is None:
        return {"disks": disks, "volumes": volumes, "acls": placement.directory_acls(output, backend, sid)}
    return {
        "disks": disks, "volumes": volumes, "acls": placement.directory_acls(output, backend, sid, journals=journals),
        "roots": {"output": str(output), "backend": str(backend), "wal": str(journals)},
    }


def run(mode, root, worldd, bot, archive, backend_root=None, *, worker_group=None, persistent_samplers=False,
        storage_on_i=False, wal_on_h=False, etcd_native_kv=False, compaction_sleep_5ms=False,
        windows_bot_guard_hints16k=False):
    wal.require(platform.system() == "Windows" and platform.machine().lower() == "amd64",
                "the capacity runner requires native Windows amd64")
    wal.require(platform.python_implementation() == "CPython" and sys.version_info >= (3, 12) and
                sys.flags.utf8_mode and len(list(Path(sys.executable).parent.glob("python*._pth"))) == 1,
                "use official embedded Windows AMD64 CPython 3.12+ with -X utf8")
    temp = Path(os.environ["TEMP"]).resolve(strict=True)
    wal.require(root.parent == temp, "output must be a new direct child of the current user's TEMP")
    windows_volume(temp)
    external_wal = storage_on_i or wal_on_h
    mac_bot = getattr(worker_group, "runs_mac_bot", False)
    if windows_bot_guard_hints16k:
        require_windows_hints16k(mode, worker_group is not None, persistent_samplers, mac_bot, wal_on_h,
                                 etcd_native_kv, compaction_sleep_5ms)
        wal.require(worker_group.runs_windows_hints16k_bot, "Windows 16K Bot launch evidence is unavailable")
    wal.require(not external_wal or (backend_root is None and (mac_bot or windows_bot_guard_hints16k)),
                "external WAL storage requires the native Mac Bot and derives its own backend root")
    name, arm = plan(mode, root, worker_group=worker_group is not None, persistent_samplers=persistent_samplers,
                     storage_on_i=storage_on_i, wal_on_h=wal_on_h, etcd_native_kv=etcd_native_kv,
                     compaction_sleep_5ms=compaction_sleep_5ms)
    output = root / name
    data, journals = output / "backend-root", Path(arm["argv"][arm["argv"].index("--etcd-wal-root") + 1])
    if external_wal:
        backend_root = Path(placement.i_storage_roots(root, wal_on_h=wal_on_h)[0])
    split = backend_root is not None
    if split:
        placement.require_backend_path(backend_root)
        backend_root = Path("I:/") / backend_root.name
        secondary = [journals, backend_root] if external_wal else [backend_root]
        wal.require(temp.drive.upper() == "C:" and all(not os.path.lexists(path) for path in secondary),
                    "external storage requires C:/TEMP output and new project directories")
        disks = placement.disk_inventory(wal_on_h=wal_on_h)
        if storage_on_i:
            placement.validate_i_storage_disks(disks)
        windows_volume(backend_root.parent)
        if wal_on_h:
            windows_volume(journals.parent)
    sid = private_output(root)
    output.mkdir()
    data.mkdir()
    owned = [data]
    if not external_wal:
        journals.mkdir()
        owned.append(journals)
    write(output / "command.json", arm["argv"])
    binaries = {role: root / "bin" / f"{role}.exe" for role in BINARIES}
    initial_inventory = None

    def observe(backend, wal_path, dest):
        observe_storage(output, backend, wal_path, dest, inventory=initial_inventory)
        if not split:
            return None

        def final():
            final_disks = placement.disk_inventory(wal_on_h=wal_on_h)
            if storage_on_i:
                placement.validate_i_storage_disks(final_disks)
            final_inventory = observe_placement(final_disks, root, backend_root, sid,
                                                journals=journals if external_wal else None)
            observe_storage(output, backend, wal_path, dest, filename="storage-layout-after.json",
                            inventory=final_inventory)

        return final

    status = 1
    try:
        environment = clean_environment(data)
        if split:
            for path in secondary:
                storage_sid = private_output(path)
                owned.append(path)
                wal.require(storage_sid == sid, "test account changed between private C/I directory creation")
            initial_inventory = observe_placement(disks, root, backend_root, sid,
                                                  journals=journals if external_wal else None)
            environment.update(backend_root=str(backend_root), work_root=str(data))
        write(output / "launch-environment.json", environment)
        build = stage(root, worldd, bot, archive, etcd_native_kv=etcd_native_kv,
                      windows_bot_guard_hints16k=windows_bot_guard_hints16k)
        write(root / "build.json", build)
        options = {} if worker_group is None else {"worker_group": worker_group}
        if compaction_sleep_5ms:
            options["compaction_sleep_5ms"] = True
        capacity.main(arm["argv"], prebuilt_binaries=binaries,
                      on_etcd_ready=observe, etcd_backend_root=backend_root, **options)
        status = 0
    except SystemExit as error:
        print(error, file=sys.stderr)
    finally:
        (output / "capacity.exit").write_text(f"{status}\n", encoding="ascii")
        for directory in owned:
            directory.rmdir()
        write(output / "cleaned-storage.json", [str(directory) for directory in owned])
    if worker_group is not None:
        return status
    return verify(mode, root, root / f"verified-{mode}.json", separate_backend=split)


def check_native_storage(output, launch, argv, layout, membership, build, *, separate_backend=False,
                         storage_on_i=False, wal_on_h=False, mac_bot_guard_hints16k=False,
                         windows_bot_guard_hints16k=False):
    environment = wal.read(output / "launch-environment.json")
    data_root = PureWindowsPath(environment["backend_root"])
    wal_root = PureWindowsPath(argv[argv.index("--etcd-wal-root") + 1])
    wal.require(launch == argv and wal_root == PureWindowsPath(layout["wal_root"]),
                "native capacity command or WAL layout differs from the offer")
    native_output = PureWindowsPath(argv[argv.index("--output") + 1])
    run_root = native_output.parent.parent
    work_root = native_output.parent / "backend-root"
    expected_environment = {"backend_root": str(work_root), "gomaxprocs": "4", "etcd_overrides": []}
    cleanup = [str(work_root), str(wal_root)]
    evidence = wal.read(output / "storage-layout.json")
    snapshots = [evidence]
    external_wal = storage_on_i or wal_on_h
    wal.require(not (storage_on_i and wal_on_h), "choose a single external WAL placement")
    wal.require(not (separate_backend and external_wal), "external WAL storage derives its own backend root")
    split_disks = separate_backend or external_wal
    if split_disks:
        placement.require_backend_path(data_root)
        expected_environment.update(backend_root=str(data_root), work_root=str(work_root))
        cleanup.append(str(data_root))
        snapshots.append(wal.read(output / "storage-layout-after.json"))
        trial_placement = evidence["placement"]
        if external_wal:
            wal.require((data_root, wal_root) == placement.i_storage_roots(run_root, wal_on_h=wal_on_h),
                        "external WAL requires separate project roots with the same run ticket")
            roots = {role: PureWindowsPath(path) for role, path in trial_placement["roots"].items()}
            wal.require(roots == {"output": run_root, "backend": data_root, "wal": wal_root},
                        "observed storage root identities differ")
            if wal_on_h:
                placement.validate_h_wal_disks(trial_placement["disks"])
                volumes = trial_placement["volumes"]
                wal.require(volumes.keys() == {"C:", "I:", "H:"} and
                            len({volume["device"] for volume in volumes.values()}) == 3,
                            "H: WAL, I: backend and C: output must use different devices")
            else:
                placement.validate_i_storage_disks(trial_placement["disks"])
        else:
            wal.require(wal_root.drive.upper() == "C:" and wal_root.is_absolute() and ".." not in wal_root.parts,
                        "separate backend must retain the C:/ WAL and work roots")
            placement.validate_disks(trial_placement["disks"])
        placement.validate_acls(trial_placement["acls"], colocated=external_wal)
        wal.require(snapshots[1]["placement"] == trial_placement, "physical disks or private ACL changed")
        for sample in snapshots:
            wal.require(sample["backend"] == trial_placement["volumes"]["I:"] and
                        sample["wal"] == trial_placement["volumes"][wal_root.drive.upper()],
                        "observed backend and WAL do not match the verified physical volumes")
    else:
        wal.require("placement" not in evidence, "run used a separate backend; use the explicit verifier option")
    wal.require(environment == expected_environment, "native process environment differs")
    wal.require(wal.read(output / "cleaned-storage.json") == cleanup,
                "missing cleanup evidence for owned temporary storage")
    for sample in snapshots:
        wal.require(sample["system"] == "Windows" and sample["machine"].lower() == "amd64",
                    "storage was not observed on native Windows amd64")
        for part, root in (("backend", data_root), ("wal", wal_root)):
            volume = sample[part]
            wal.require(volume["filesystem"] == "NTFS" and volume["drive"].lower() == root.drive.lower() and
                        re.fullmatch(r"[a-z]:", root.drive.lower()) and type(volume["serial"]) is int,
                        "missing local NTFS volume evidence")
        wal.require(sample["members"].keys() == membership["members"].keys(),
                    "storage evidence differs from the observed voters")
    files = [set() for _ in snapshots]
    case = output / "capacity" / f"mmo-{argv[argv.index('--workers') + 1]}"
    for member in layout["configured_members"]:
        name = member["name"]
        record = membership["members"][name]
        native_db = PureWindowsPath(record["data_dir"])
        native_wal = PureWindowsPath(record["wal_dir"])
        wal.require(all(re.fullmatch(r"http://127\.0\.0\.1:[1-9][0-9]{0,4}", member[key])
                        for key in ("client", "peer")) and native_db.parent.parent == data_root and
                    native_wal.parent.parent == wal_root and native_db.name == native_wal.name == name,
                    f"{name} escaped the loopback and storage boundary")
        wal.require(record["etcd_version"] == ETCD_VERSION["etcd Version"] and
                    record["etcd_git_sha"] == ETCD_VERSION["Git SHA"], f"{name} etcd release changed")
        rows = [json.loads(line) for line in (case / f"etcd-{name}.log").read_text().splitlines()
                if line.startswith("{")]
        command, = [row["args"] for row in rows if row["msg"] == "Running: "]
        launch_binary = run_root / "bin" / "etcd.exe"
        wal.require(PureWindowsPath(command[0]) == launch_binary and
                    not any("environment variable" in row["msg"] for row in rows),
                    f"{name} ignored the isolated etcd launch environment")
        for flag, expected in (("--listen-client-urls", member["client"]), ("--listen-peer-urls", member["peer"]),
                               ("--auto-compaction-mode", "periodic"), ("--auto-compaction-retention", "30s"),
                               ("--quota-backend-bytes", "6442450944")):
            wal.require(command.count(flag) == 1 and command[command.index(flag) + 1] == expected,
                        f"{name} startup differs at {flag}")
        for sample, seen in zip(snapshots, files, strict=True):
            db, journals = (sample["members"][name][key] for key in ("db", "wal"))
            wal.require(PureWindowsPath(db["path"]) == native_db / "member" / "snap" / "db" and journals and
                        all(PureWindowsPath(item["path"]).parent == native_wal and
                            PureWindowsPath(item["path"]).suffix == ".wal" for item in journals),
                        f"{name} actual files differ from the backend and WAL paths")
            for partition, rows in (("backend", [db]), ("wal", journals)):
                for item in rows:
                    key = (item["device"], item["inode"])
                    wal.require(item["device"] == sample[partition]["device"] and
                                item["inode"] > 0 and item["size"] > 0 and key not in seen,
                                f"{name} has missing or shared NTFS storage")
                    seen.add(key)
        if split_disks:
            wal.require(evidence["members"][name]["db"]["inode"] == snapshots[1]["members"][name]["db"]["inode"],
                        f"{name} backend file was replaced during the run")
    check_bot_report_build(case, build, mac_bot_guard_hints16k, windows_bot_guard_hints16k=windows_bot_guard_hints16k)
    return {**evidence, "after": snapshots[1]} if split_disks else evidence


def check_bot_report_build(case, build, mac_bot_guard_hints16k, *, windows_bot_guard_hints16k=False):
    report = wal.read(case / "report.json")
    hints16k = mac_bot_guard_hints16k or windows_bot_guard_hints16k
    expected = GUARD_HINTS16K_BOT_COMMIT if hints16k else COMMIT
    wal.require(build["commit"] == COMMIT and report["git_commit"] == expected and report["git_modified"] is False and
                report["go_version"] == "go1.27.1" and report["gomaxprocs"] == 4,
                "Bot build identity or process limits differ from the fixed offer")
    if hints16k:
        raw = wal.read(case / "bot-report.raw.json")
        system_arch = ("windows", "amd64") if windows_bot_guard_hints16k else ("darwin", "arm64")
        wal.require((raw["os"], raw["architecture"]) == system_arch and
                    all(report.get(key) == value for key, value in raw.items()) and raw["git_commit"] == expected,
                    "Windows did not preserve the selected 16K Bot raw report")


def require_windows_hints16k(mode, worker_group, persistent_samplers, mac_bot, wal_on_h,
                             etcd_native_kv, compaction_sleep_5ms):
    wal.require(mode in T_EDGE_MODES and worker_group and persistent_samplers and not mac_bot and
                wal_on_h and etcd_native_kv and not compaction_sleep_5ms,
                "Windows 16K Bot requires the persistent mac-six T-edge native KV H-WAL fixture at 10 ms")


def sampler_counts(case):
    return {kind: wal.read(case / filename)[COUNTS_FIELD]
            for kind, filename in (("worker", "worker-cadence.json"), ("etcd", "resource-observation.json"))}


def check_sampler_counts(case, start, end):
    captured = sampler_counts(case)
    recomputed = {
        "worker": connection_counts(row for row in wal.rows(case / "worker-ticks.jsonl")
                                    if wal.in_window(row, start, end)),
        "etcd": connection_counts(row for row in wal.rows(case / "resource-samples.jsonl")
                                  if row["kind"] == "etcd" and wal.in_window(row, start, end)),
    }
    for kind, totals in recomputed.items():
        wal.require(totals == captured[kind] and all(type(count) is int for count in captured[kind].values())
                    and totals["reused"] > 0, f"{kind} sampler connection evidence differs or shows no reuse")
    return recomputed


def check_native_kv_metrics(case, workers, report, result):
    counts = {}
    issues = result["issues"]
    if report.get("etcd_native_kv") is not True:
        issues.append("capacity report did not select native etcd KV")
    for worker in range(workers):
        paths = [case / f"worker-{worker}-{phase}.prom" for phase in ("before", "after")]
        for path in paths:
            if scaling.exact_gauge(path, "dwe_world_etcd_native_kv_enabled") != 1:
                issues.append(f"{path.name} did not enable native etcd KV")
            result["sha256"][path.name] = sha(path)
        deltas = {}
        for operation in ("exact_read", "write"):
            metric = f'dwe_world_etcd_native_kv_requests_total{{operation="{operation}"}}'
            before, after = (scaling.exact_gauge(path, metric) for path in paths)
            deltas[operation] = after - before
            if not 0 <= before < after:
                issues.append(f"Worker {worker} lacked a positive native KV {operation} request delta")
        counts[f"node-{worker}"] = deltas
    result["native_kv_requests"] = counts
    result["passed"] = result["passed"] and not issues


def verify(mode, root, report_path, *, separate_backend=False, worker_group=False, persistent_samplers=False,
           mac_bot=False, storage_on_i=False, wal_on_h=False, etcd_native_kv=False, compaction_sleep_5ms=False,
           mac_bot_guard_hints16k=False, windows_bot_guard_hints16k=False):
    fixture = SPLIT_FIXTURE if separate_backend else FIXTURE
    if worker_group:
        fixture = "windows-ntfs-segment-of-two-native-hosts"
    trial = {"fixture": fixture, "mode": mode}
    if storage_on_i:
        trial["storage_on_i"] = True
    if wal_on_h:
        trial["wal_on_h"] = True
    if etcd_native_kv:
        trial["etcd_native_kv"] = True
    if compaction_sleep_5ms:
        trial["compaction_sleep_5ms"] = True
    if mac_bot_guard_hints16k:
        trial["mac_bot_guard_hints16k"] = True
    external_wal = storage_on_i or wal_on_h
    try:
        if windows_bot_guard_hints16k:
            require_windows_hints16k(mode, worker_group, persistent_samplers, mac_bot, wal_on_h,
                                     etcd_native_kv, compaction_sleep_5ms)
            trial["windows_bot_guard_hints16k"] = True
        wal.require(not external_wal or ((mac_bot or windows_bot_guard_hints16k) and not separate_backend),
                    "external WAL storage requires the native Mac Bot and derives its own backend root")
        if mac_bot:
            wal.require(worker_group and persistent_samplers and mode in T_EDGE_MODES,
                        "Mac Bot requires the fixed persistent native T-edge fixture")
        wal.require(not mac_bot_guard_hints16k or (mac_bot and wal_on_h and etcd_native_kv),
                    "16K Bot requires the native KV H-WAL Mac Bot fixture")
        name = "mmo-20hz-2" if mode == "smoke" and not worker_group else "mmo-20hz-8"
        recorded = wal.read(root / name / "command.json")
        saved_root = PureWindowsPath(recorded[recorded.index("--output") + 1]).parent.parent
        wal.require(saved_root.is_absolute(), "recorded Windows launch root is not absolute")
        _, arm = plan(mode, saved_root, worker_group=worker_group, persistent_samplers=persistent_samplers,
                      storage_on_i=storage_on_i, wal_on_h=wal_on_h, etcd_native_kv=etcd_native_kv,
                      compaction_sleep_5ms=compaction_sleep_5ms)
        build = wal.read(root / "build.json")
        wal.require((build["commit"], build["fixture_goos"], build["fixture_goarch"]) == (COMMIT, "windows", "amd64"),
                    "wrong Windows build identity")
        wal.require(build.get("windows_bot_commit") == (GUARD_HINTS16K_BOT_COMMIT if windows_bot_guard_hints16k else None),
                    "Windows Bot source differs from the selected build")
        wal.require(build["sha256"].keys() == set(BINARIES), "incomplete staged executable digests")
        for command in BINARIES:
            image = root / "bin" / f"{command}.exe"
            wal.require(sha(image) == build["sha256"][command], f"{command} changed")
            executable(image, command=command if command != "etcd" else None, etcd_native_kv=etcd_native_kv,
                       windows_bot_guard_hints16k=windows_bot_guard_hints16k)
        if etcd_native_kv:
            kv = native_kv_build(root / KV_BUILD_RECEIPT, root / "bin/worldd.exe", "windows/amd64")
            wal.require(all(build.get(field) == value for field, value in kv.items()),
                        "Windows staging did not bind the actual tagged Worker build receipt")
        archive = root / ETCD_ZIP
        wal.require(sha(archive) == ETCD_SHA256 and
                    "--unsafe-no-fsync 'false'" in (root / "etcd-help.txt").read_text(encoding="utf-8"),
                    "official etcd distribution or fsync-default evidence differs")
        with zipfile.ZipFile(archive) as source, source.open(etcd_archive_member(source)) as stream:
            wal.require(file_digest(stream, "sha256").hexdigest() == build["sha256"]["etcd"],
                        "etcd.exe differs from the pinned Windows distribution")
        wal.require(build["tools"].keys() == set(EVIDENCE_TOOLS), "incomplete capacity tool digests")
        for tool, expected in build["tools"].items():
            wal.require(sha(Path(__file__).with_name(tool)) == expected,
                        f"offline verification tool differs from the captured run at {tool}")
        result = scaling.verify_arm(root, name, arm, build, wal, schedules,
                                    native_storage=partial(check_native_storage, separate_backend=separate_backend,
                                                           storage_on_i=storage_on_i, wal_on_h=wal_on_h,
                                                           mac_bot_guard_hints16k=mac_bot_guard_hints16k,
                                                           windows_bot_guard_hints16k=windows_bot_guard_hints16k),
                                    native_path=PureWindowsPath, bot_platform=("darwin", "arm64") if mac_bot else None)
        case = root / name / "capacity" / f"mmo-{arm['workers']}"
        resource_path = case / "resource-observation.json"
        resource = wal.read(resource_path)
        process_limits = {role: {"gomaxprocs": "4", "source": "environment"} for role in ("worker", "etcd", "bot")}
        wal.require(resource["host"]["system"] == "Windows" and resource["host"]["machine"].lower() == "amd64" and
                    resource["process_limits"] == process_limits,
                    "resource platform or process limits differ from the fixed offer")
        report = wal.read(case / "report.json")
        if etcd_native_kv:
            check_native_kv_metrics(case, arm["workers"], report, result)
            result["sha256"][KV_BUILD_RECEIPT] = kv["native_kv_build_sha256"]
        start, end = (report[f"workload_{part}_unix_ns"] for part in ("started", "ended"))
        if persistent_samplers:
            trial[COUNTS_FIELD] = check_sampler_counts(case, start, end)
        resources = wal.storage_samples(case, start, end, allow_partial_process=True)
        wal.require(all(hist["last_count"] > hist["first_count"] for voter in resources["voters"].values()
                        for hist in voter["histograms"].values()),
                    "a voter has no in-window WAL fsync or backend commit activity")
        processes = resources["process_capture"]
        wal.require(processes["status"] == "captured" and set(processes["sources"]) == {"windows_working_set"},
                    "incomplete Windows process CPU/RSS sample coverage")
        result["resources"] = resources
        for path in (root / "build.json", root / "etcd-help.txt", root / name / "capacity.exit",
                     root / name / "launch-environment.json", root / name / "cleaned-storage.json", resource_path,
                     *sorted(case.glob("etcd-capacity-*.log"))):
            result["sha256"][path.name] = sha(path)
        if persistent_samplers:
            artifact = case / "worker-cadence.json"
            result["sha256"][artifact.name] = sha(artifact)
        if separate_backend or external_wal:
            after = root / name / "storage-layout-after.json"
            result["sha256"][after.name] = sha(after)
        trial.update(result)
    except (ArithmeticError, IndexError, KeyError, OSError, TypeError, ValueError) as error:
        trial.update(passed=False, issues=[str(error)])
    write(report_path, trial)
    print(json.dumps({"fixture": fixture, "mode": mode, "passed": trial["passed"], "issues": trial["issues"]}))
    return int(not trial["passed"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("plan", "run", "verify"):
        sub = actions.add_parser(action)
        sub.add_argument("--output", required=True, type=Path)
        sub.add_argument("--mode", choices=MODES, default="smoke")
        if action == "run":
            for executable in ("worldd", "bot", "etcd-zip"):
                sub.add_argument(f"--{executable}", required=True, type=Path)
            sub.add_argument("--backend-root", type=Path, help="optional fresh I:/dwe-native-mmo-backend-<token>")
        elif action == "verify":
            sub.add_argument("--separate-backend", action="store_true", help="verify an explicit I:/ backend trial")
    args = parser.parse_args()
    if args.action == "plan":
        name, arm = plan(args.mode, PureWindowsPath(args.output))
        print(json.dumps({"fixture": FIXTURE, "arms": {name: arm}}, indent=2))
        return 0
    if args.action == "run" and args.backend_root is not None:
        wal.require(not os.path.lexists(args.output), "split placement requires a fresh non-reparse output path")
    root = args.output.resolve(strict=args.action == "verify")
    if args.action == "run":
        return run(args.mode, root, args.worldd, args.bot, args.etcd_zip, args.backend_root)
    return verify(args.mode, root, root / f"verified-{args.mode}-recomputed.json",
                  separate_backend=args.separate_backend)


if __name__ == "__main__":
    raise SystemExit(main())
