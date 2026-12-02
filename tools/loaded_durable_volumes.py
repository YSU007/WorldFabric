"""Capture Linux bind-backed Docker volume and filesystem identity for a loaded soak."""

import argparse
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil

from loaded_recovery_modes import STICKY_25K_SOAK_MODE
from wal_media_experiment import BACKEND, WAL


FLAG = "--durable-volume-root"
FIELD = "durable_volume_root"
JOURNAL = "durable-volumes.json"
CLEANUP = "durable-volumes-cleanup.json"
RUNTIME = "durable_volume_mounts"
BOOT_ID = Path("/proc/sys/kernel/random/boot_id")
DRIVER = "local"
TARGETS = ((BACKEND, "data"), (WAL, "wal"))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def canonical_path(value):
    raw = os.fspath(value)
    path = PurePosixPath(raw)
    require(path.is_absolute() and path.anchor == "/" and ".." not in path.parts and
            str(path) == raw and not any(ord(char) < 32 for char in raw),
            "expected a canonical absolute Linux path")
    return path


def volume_root(mode, declared, *, btrfs_nocow=False):
    if declared is None:
        return None
    require(mode == STICKY_25K_SOAK_MODE and not btrfs_nocow,
            f"{FLAG} requires the 25k soak and ordinary ext4 durability")
    root = canonical_path(declared)
    require(root != PurePosixPath("/"), f"{FLAG} requires an existing external ext4 directory")
    return str(root)


def boot_id():
    return BOOT_ID.read_text().strip()


def unescape(value):
    return re.sub(r"\\(040|011|012|134)", lambda match: chr(int(match[1], 8)), value)


def mount_table(lines):
    for line in lines:
        left, right = line.split(" - ", 1)
        fields, mounted = left.split(), right.split()
        yield {"device": fields[2], "root": unescape(fields[3]), "target": unescape(fields[4]),
               "filesystem": mounted[0], "source": unescape(mounted[1]),
               "writable": "rw" in fields[5].split(",") and "rw" in mounted[2].split(",")}


def witness(path, *, exact=False):
    path = Path(path)
    require(path.resolve(strict=True) == path and path.is_dir(),
            f"{path} must be a canonical Linux directory")
    stat = path.stat()
    device = f"{os.major(stat.st_dev)}:{os.minor(stat.st_dev)}"
    with Path("/proc/self/mountinfo").open() as stream:
        candidates = [row for row in mount_table(stream) if row["device"] == device and
                      (PurePosixPath(row["target"]) == path or not exact and PurePosixPath(row["target"]) in path.parents)]
    require(candidates, f"no actual Linux mount for {path}")
    mount = max(candidates, key=lambda row: len(PurePosixPath(row["target"]).parts))
    require(sum(row["target"] == mount["target"] for row in candidates) == 1,
            f"ambiguous Linux mount for {path}")
    return {"path": str(path), "inode": stat.st_ino, "mount": mount}


def filesystem_path(entry):
    path, mount = canonical_path(entry["path"]), entry["mount"]
    target = canonical_path(mount["target"])
    require(target == path or target in path.parents, "observed mount does not cover its directory")
    require(re.fullmatch(r"\d+:\d+", mount["device"]) is not None and mount["filesystem"] and mount["source"] and
            type(mount["writable"]) is bool and type(entry["inode"]) is int and entry["inode"] > 0,
            "invalid Linux filesystem identity")
    return canonical_path(mount["root"]) / path.relative_to(target)


def volume_options(backing_path):
    return {"type": "none", "o": "bind", "device": str(backing_path)}


def create_command(owner, name, options):
    return ["docker", "volume", "create", "--driver", DRIVER, "--label", owner,
            *(arg for key, value in options.items() for arg in ("--opt", f"{key}={value}")), name]


def verify_inspection(inspection, docker_root, owner, name, options):
    label, value = owner.split("=", 1)
    require(isinstance(inspection, list) and len(inspection) == 1, "expected one Docker volume inspection")
    observed = inspection[0]
    require(observed["Name"] == name and observed["Driver"] == DRIVER and observed["Scope"] == DRIVER and
            observed["Labels"] == {label: value} and observed["Options"] == options and
            canonical_path(observed["Mountpoint"]) == canonical_path(docker_root) / "volumes" / name / "_data",
            "Docker volume does not match its owned local bind definition")


def prepare(root, docker_root, token):
    external = witness(root)
    docker = witness(docker_root)
    require(external["mount"]["filesystem"] == "ext4" and external["mount"]["writable"] and
            external["mount"]["device"] != docker["mount"]["device"],
            "durable volume root must be writable ext4 on a different device from the Docker data root")
    trial = Path(root) / (token + "-durable")
    trial.mkdir(mode=0o700)
    try:
        directories = []
        for target, kind in TARGETS:
            backing = trial / kind
            backing.mkdir(mode=0o700)
            directories.append({"name": token + "-" + kind, "target": target, "backing": witness(backing)})
        return {"version": 1, "boot_id": boot_id(), "external_root": external, "docker_root": docker,
                "trial": witness(trial), "volumes": directories}
    except Exception:
        # No Docker volume has been created yet.
        shutil.rmtree(trial)
        raise


def remove_backing(backing, evidence):
    trial = backing["trial"]
    require(witness(trial["path"]) == trial, "refusing to remove a replaced durable fixture directory")
    shutil.rmtree(trial["path"])
    write(evidence / CLEANUP, {"removed": trial["path"], "device": trial["mount"]["device"], "inode": trial["inode"]})


def write(path, payload):
    path.write_text(json.dumps(payload, indent=2) + "\n")


def capture(output):
    layout = output / "storage-layout.json"
    data = json.loads(layout.read_text())
    mounts = {target: witness(target, exact=True) for target, _ in TARGETS}
    require(all(entry["mount"]["filesystem"] == "ext4" and entry["mount"]["writable"] for entry in mounts.values()) and
            len({entry["mount"]["device"] for entry in mounts.values()}) == 1 and
            len({entry["inode"] for entry in mounts.values()}) == len(TARGETS) and
            all(next(Path(target).iterdir(), None) is None for target in mounts),
            "expected two distinct empty writable ext4 bind-backed volumes")
    data[RUNTIME] = {"boot_id": boot_id(), "mounts": mounts}
    write(layout, data)


def verify_backing(journal, cleanup, runtime, declared, token, owner, operator_boot):
    root = canonical_path(declared)
    external, docker, trial = (journal[key] for key in ("external_root", "docker_root", "trial"))
    trial_path = root / (token + "-durable")
    require(type(journal["version"]) is int and journal["version"] == 1 and
            journal["boot_id"] == runtime["boot_id"] == operator_boot and
            re.fullmatch("[0-9a-f-]{36}", operator_boot),
            "both mount identities must use the fixture's kernel boot")
    for entry in (external, docker, trial):
        filesystem_path(entry)
    require(external["path"] == str(root) and trial["path"] == str(trial_path) and
            trial["mount"] == external["mount"] and external["mount"]["filesystem"] == "ext4" and
            external["mount"]["writable"] and external["mount"]["device"] != docker["mount"]["device"],
            "external volume target is not on the claimed distinct writable ext4 device")
    require(cleanup == {"removed": str(trial_path), "device": trial["mount"]["device"], "inode": trial["inode"]},
            "durable trial subdirectory cleanup does not identify the exact owned mount inode")
    used_inodes = {external["inode"], trial["inode"]}
    results = {}
    require(set(runtime["mounts"]) == {target for target, _ in TARGETS} and len(journal["volumes"]) == len(TARGETS),
            "expected exactly two independently identified fixture volumes")
    for record, (target, kind) in zip(journal["volumes"], TARGETS, strict=True):
        volume = token + "-" + kind
        backing = record["backing"]
        options = volume_options(trial_path / kind)
        require(record["name"] == volume and record["target"] == target and backing["path"] == options["device"] and
                backing["mount"] == external["mount"] and backing["inode"] not in used_inodes and
                record["create_argv"] == create_command(owner, volume, options) and
                record["inspect_argv"] == ["docker", "volume", "inspect", volume],
                "volume ownership, backing path or archived Docker argv differs")
        verify_inspection(record["inspection"], docker["path"], owner, volume, options)
        actual = runtime["mounts"][target]
        require(actual["path"] == actual["mount"]["target"] == target and
                actual["mount"]["device"] == backing["mount"]["device"] and
                actual["mount"]["filesystem"] == "ext4" and actual["mount"]["writable"] and
                actual["inode"] == backing["inode"] and filesystem_path(actual) == filesystem_path(backing),
                "container mount does not use its verified host backing directory and inode")
        used_inodes.add(backing["inode"])
        results[target] = {"device": actual["mount"]["device"], "inode": actual["inode"],
                           "filesystem_path": str(filesystem_path(actual))}
    return {"root": str(root), "external_device": external["mount"]["device"],
            "docker_root_device": docker["mount"]["device"], "volumes": results, "trial_directory_removed": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("evidence", type=Path)
    capture(parser.parse_args().evidence)
