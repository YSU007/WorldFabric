"""Collect optional Linux I/O counters without assigning kernel-wide activity to the fixture."""

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re


FLAG = "--linux-io-sample-ms"
OBSERVATION = "linux-io-observation.json"
SAMPLES = "linux-io-samples.jsonl"
MIN_MS, MAX_MS = 1000, 60000
SOURCES = {
    "pressure": "linux_kernel",
    "diskstats": "linux_kernel",
    "cgroup": "shared_fixture_process_cgroup_v2",
}
PROC = Path("/proc")
CGROUP = Path("/sys/fs/cgroup")
_DEVICE = re.compile(r"[A-Za-z0-9_.!+-]{1,128}")
_DEVNUM = re.compile(r"[0-9]{1,10}:[0-9]{1,10}")
_DISK_FIELDS = (
    "read_ios", "read_merges", "read_sectors", "read_ms",
    "write_ios", "write_merges", "write_sectors", "write_ms",
    "in_flight", "busy_ms", "weighted_io_ms",
    "discard_ios", "discard_merges", "discard_sectors", "discard_ms",
    "flush_ios", "flush_ms",
)
_CGROUP_FIELDS = {"rbytes", "wbytes", "rios", "wios", "dbytes", "dios"}


def add_argument(parser):
    parser.add_argument(FLAG, type=int, default=0,
                        help=f"Linux I/O diagnostics interval ({MIN_MS}–{MAX_MS} ms, 0 disables)")


def validate_interval(value):
    if type(value) is not int or (value != 0 and not MIN_MS <= value <= MAX_MS):
        raise ValueError(f"{FLAG} must be 0 or between {MIN_MS} and {MAX_MS}")


def _read(path, limit):
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("source exceeds byte budget")
    return data.decode("ascii")


def _uint(raw):
    if not re.fullmatch(r"[0-9]{1,20}", raw) or int(raw) >= 1 << 64:
        raise ValueError("invalid counter")
    return int(raw)


def _pressure(raw):
    result = {}
    for line in raw.splitlines():
        kind, *stats = line.split()
        data = dict(item.split("=", 1) for item in stats)
        if kind not in ("some", "full") or kind in result or len(stats) != 4 or set(data) != {
            "avg10", "avg60", "avg300", "total",
        }:
            raise ValueError("invalid I/O pressure sample")
        total = _uint(data.pop("total"))
        if not all(re.fullmatch(r"[0-9]{1,3}\.[0-9]{2}", value) and float(value) <= 100
                   for value in data.values()):
            raise ValueError("invalid I/O pressure averages")
        result[kind] = {**data, "total_us": total}
    if not result:
        raise ValueError("empty I/O pressure sample")
    return result


def _diskstats(raw):
    result = {}
    for line in raw.splitlines():
        major, minor, name, *values = line.split()
        device = f"{major}:{minor}"
        if not _DEVNUM.fullmatch(device) or device in result or not _DEVICE.fullmatch(name) or not 11 <= len(values) <= 32:
            raise ValueError("invalid diskstats row")
        result[device] = {"device": name, **dict(zip(_DISK_FIELDS, map(_uint, values)))}
    if not result:
        raise ValueError("empty diskstats sample")
    return result


def _path(raw):
    path = PurePosixPath(raw)
    if not path.is_absolute() or ".." in path.parts or "\\" in raw or str(path) != raw or raw.startswith("//"):
        raise ValueError("unrecognized cgroup path")
    return path


def _cgroup_path():
    groups = [line.removeprefix("0::") for line in _read(PROC / "self/cgroup", 4096).splitlines()
              if line.startswith("0::")]
    if len(groups) != 1:
        raise ValueError("no unique cgroup v2 membership")
    group = _path(groups[0])
    roots = []
    for line in _read(PROC / "self/mountinfo", 256 << 10).splitlines():
        fields, _, superblock = line.partition(" - ")
        left = fields.split()
        if len(left) >= 5 and left[4] == str(CGROUP) and superblock.startswith("cgroup2 "):
            roots.append(_path(left[3]))
    if len(roots) != 1:
        raise ValueError("no unique cgroup v2 mount")
    root = roots[0]
    if group == PurePosixPath("/") and root == group:
        # A private cgroup namespace may report the same paths as the
        # kernel root. No independent container attribution is available.
        raise ValueError("cgroup root is ambiguous")
    return CGROUP if group == PurePosixPath("/") else CGROUP / group.relative_to(root)


def _cgroup_io(targets):
    path = _cgroup_path()
    members = {_uint(pid) for pid in _read(path / "cgroup.procs", 64 << 10).splitlines()}
    if os.getpid() not in members or any(t.process.poll() is None and t.process.pid not in members for t in targets):
        raise ValueError("fixture processes do not share the sampled cgroup")
    result = {}
    for line in _read(path / "io.stat", 64 << 10).splitlines():
        device, *tokens = line.split()
        values = dict(token.split("=", 1) for token in tokens)
        if not _DEVNUM.fullmatch(device) or device in result or len(values) != len(tokens):
            raise ValueError("invalid cgroup I/O identity")
        counters = {key: _uint(value) for key, value in values.items() if key in _CGROUP_FIELDS}
        if not {"rbytes", "wbytes", "rios", "wios"} <= counters.keys():
            raise ValueError("missing cgroup read or write counters")
        result[device] = counters
    if not result:
        raise ValueError("no accounted cgroup devices")
    return result


def sample(targets):
    result, missing = {}, {}
    if platform.system() != "Linux":
        return {"values": result, "unavailable": dict.fromkeys(SOURCES, "platform is not Linux")}
    readers = {
        "pressure": lambda: _pressure(_read(PROC / "pressure/io", 4096)),
        "diskstats": lambda: _diskstats(_read(PROC / "diskstats", 64 << 10)),
        "cgroup": lambda: _cgroup_io(targets),
    }
    for source, read in readers.items():
        try:
            result[source] = read()
        except FileNotFoundError:
            missing[source] = "source not present"
        except PermissionError:
            missing[source] = "permission denied"
        except (OSError, ValueError) as err:
            missing[source] = str(err)[:160] or "source unreadable or cannot be attributed"
    return {"values": result, "unavailable": missing}


def verify_observation(directory, start, end, interval, *, profile="mmo"):
    observation = json.loads(_read(directory / OBSERVATION, 4096))
    if (observation.get("interval_ms") != interval or observation.get("scopes") != SOURCES
            or observation.get("profile") != profile
            or observation.get("workload_started_unix_ns") != start
            or observation.get("workload_ended_unix_ns") != end):
        raise ValueError("Linux I/O observation does not match the selected workload")
    path = directory / SAMPLES
    digest = hashlib.sha256()
    coverage = dict.fromkeys(SOURCES, 0)
    count, errors, previous = 0, 0, 0
    if "file" in observation:
        if observation["file"] != SAMPLES or path.stat().st_size > 24 << 20 or observation.get("marker_unix_ns") != start:
            raise ValueError("invalid Linux I/O sample file or marker")
        with path.open("rb") as stream:
            for line in stream:
                digest.update(line)
                row = json.loads(line)
                begin, finish = row["started_monotonic_ns"], row["ended_monotonic_ns"]
                if (row["kind"] != "linux_io" or not 0 < begin <= finish or begin < previous
                        or not start <= row["started_unix_ns"] <= row["ended_unix_ns"] <= end):
                    raise ValueError("Linux I/O sample is unordered or outside the workload")
                previous = finish
                count += 1
                if "error" in row:
                    errors += 1
                    continue
                values, unavailable = row["values"], row["unavailable"]
                if (set(values) & set(unavailable) or set(values) | set(unavailable) != SOURCES.keys()
                        or not all(isinstance(value, dict) and value for value in values.values())
                        or not all(isinstance(reason, str) and reason for reason in unavailable.values())):
                    raise ValueError("Linux I/O sample does not identify every source")
                for source in values:
                    coverage[source] += 1
    elif path.exists():
        raise ValueError("unlisted Linux I/O sample file")
    received, exhausted = observation["received"], observation["memory_budget_exhausted"]
    if (type(received) is not int or received < count or type(exhausted) is not bool
            or (observation["in_window"], observation["in_window_errors"], observation["coverage"]) != (count, errors, coverage)):
        raise ValueError("Linux I/O sample coverage disagrees with the observation")
    status = ("unavailable" if not any(coverage.values()) else "truncated" if exhausted else
              "captured" if all(value == count for value in coverage.values()) else "partial")
    if observation["status"] != status:
        raise ValueError("Linux I/O status disagrees with source coverage")
    if "file" in observation:
        observation["samples_sha256"] = digest.hexdigest()
    return observation
