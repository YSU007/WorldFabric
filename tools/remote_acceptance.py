#!/usr/bin/env python3
"""Validate an explicit test mesh and record cross-Worker acceptance evidence."""

import argparse
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timezone
from http.client import HTTPException
import ipaddress
import json
import math
import os
from pathlib import Path
import re
import socket
import stat
import subprocess
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import UUID, uuid4

from worker_cadence import (
    METRICS_RESPONSE_LIMIT, add_tick_arguments, collect_worker_ticks, validate_tick_arguments, write_worker_cadence,
)
from workload_schedule import go_duration_ns, summarize_bot_schedule


HTTP_LIMIT = 8 << 20
STORE_AUDIT_LIMIT = 64 << 10
AUDIT_RECORD_FIELDS = {"entity", "node", "cell", "epoch", "record_revision", "version", "view_version",
                       "deleted", "position", "velocity", "receipts"}
APPLIED_RECEIPT_FIELDS = {"id", "found", "revision", "outcome", "owner", "epoch", "version", "view_version"}
COUNTERS = (
    "dwe_world_ticks_total",
    "dwe_world_replica_bytes_total",
    "dwe_world_handoffs_total",
    "dwe_world_handoff_failures_total",
)
NAME = re.compile(r"[A-Za-z0-9_.-]{1,96}\Z")
WORKER_IDENTITY_FIELDS = {"world", "space", "node", "cell", "incarnation"}
WORKER_INFO_SERIES = re.compile(r"^dwe_world_worker_info(?:\{|[ \t]|$)")
WORKER_INFO_SAMPLE = re.compile(r"dwe_world_worker_info\{(.*)\}[ \t]+1[ \t]*")
WORKER_INFO_LABEL = re.compile(r'[ \t]*([a-z_][a-z_0-9]*)[ \t]*=[ \t]*"((?:[^"\\\n]|\\[n"\\])*)"[ \t]*(,|$)')
PROMETHEUS_ESCAPES = {"n": "\n", '"': '"', "\\": "\\"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


OPENER = build_opener(ProxyHandler({}), NoRedirect())


class WorkerIdentityError(ValueError):
    pass


class AcceptanceHTTPStatus(ValueError):
    def __init__(self, endpoint, path, status, code=None):
        suffix = f" ({code})" if code else ""
        super().__init__(f"{endpoint}{path} returned HTTP {status}{suffix}")
        self.status = status
        self.code = code


@dataclass(frozen=True)
class Worker:
    node: str
    cell: str
    endpoint: str
    ops: str
    host_id: str


@dataclass(frozen=True)
class StoreAudit:
    worldctl: Path
    endpoints: dict[str, list[str]]
    tls_args: tuple[str, ...] = ()


def utcnow():
    return datetime.now(timezone.utc).isoformat()


def base_url(value):
    if not isinstance(value, str) or any(char.isspace() or char in ",?#" for char in value):
        raise ValueError("invalid Worker base URL")
    url = urlsplit(value)
    port = url.port
    if (url.scheme not in ("http", "https") or not url.hostname or url.username is not None
            or url.password is not None or url.path not in ("", "/") or port == 0):
        raise ValueError("Worker base URLs must be HTTP(S) origins without credentials")
    host = url.hostname.lower()
    if "%" in host:
        raise ValueError("scoped or encoded Worker host addresses are unsupported")
    try:
        host = ipaddress.ip_address(host).compressed
    except ValueError:
        host = host.rstrip(".")
        if not re.fullmatch(r"[a-z0-9.-]+", host):
            raise ValueError("invalid Worker hostname") from None
    authority = f"[{host}]" if ":" in host else host
    if port is not None and port != (443 if url.scheme == "https" else 80):
        authority += f":{port}"
    return f"{url.scheme}://{authority}"


def configured(mesh_path, manifest_path, local):
    with mesh_path.open() as handle:
        permissions = os.fstat(handle.fileno()).st_mode
        if not stat.S_ISREG(permissions) or permissions & 0o077:
            raise ValueError("mesh config must be a private regular file (for example mode 0600)")
        mesh = json.load(handle)
    with manifest_path.open() as handle:
        manifest = json.load(handle)
    if not all(isinstance(item, dict) for item in (mesh, manifest)):
        raise ValueError("mesh and manifest must be JSON objects")
    for key in ("world", "space", "secret", "client_token"):
        if not isinstance(mesh.get(key), str) or not mesh[key]:
            raise ValueError(f"mesh config needs {key}")
    ref = manifest.get("inventory_reference")
    if not isinstance(ref, str) or not 1 <= len(ref) <= 160 or not ref.isprintable() or not ref.strip():
        raise ValueError("manifest needs an inventory_reference identifying the host evidence")
    raw = manifest.get("workers")
    assignments = mesh.get("assignments")
    if not isinstance(raw, list) or not isinstance(assignments, list) or len(raw) < 2 or len(raw) != len(assignments):
        raise ValueError("manifest must list every active Worker in a mesh with at least two Cells")
    by_node = {}
    cells = set()
    for assignment in assignments:
        if not isinstance(assignment, dict):
            raise ValueError("mesh assignment must be a JSON object")
        node, cell = assignment.get("node"), assignment.get("cell")
        if (not isinstance(node, str) or not NAME.fullmatch(node)
                or not isinstance(cell, str) or not NAME.fullmatch(cell)
                or node in by_node or cell in cells):
            raise ValueError("mesh config must use distinct Worker and Cell IDs")
        by_node[node] = assignment
        cells.add(cell)
    workers = []
    for item in raw:
        if not isinstance(item, dict):
            raise ValueError("manifest Worker must be a JSON object")
        node = item.get("node")
        if not isinstance(node, str) or node not in by_node:
            raise ValueError("manifest names a Worker absent from the mesh configuration")
        host_value = item.get("physical_host_id")
        if not isinstance(host_value, str):
            raise ValueError("manifest Worker needs a physical_host_id UUID")
        host_id = UUID(host_value)
        if host_id.int in (0, (1 << 128) - 1):
            raise ValueError("placeholder UUIDs cannot identify a physical host")
        workers.append(Worker(node, by_node[node]["cell"], base_url(item["endpoint"]),
                              base_url(item["ops"]), str(host_id)))
    for field in ("node", "endpoint", "ops"):
        if len({getattr(worker, field) for worker in workers}) != len(workers):
            raise ValueError(f"manifest repeats Worker {field}")
    if not local and len({worker.host_id for worker in workers}) != len(workers):
        raise ValueError("repeated physical host UUID cannot establish independent hosts")
    return mesh, ref, workers


def address(text):
    parsed = ipaddress.ip_address(text)
    if isinstance(parsed, ipaddress.IPv6Address) and parsed.ipv4_mapped is not None:
        return parsed.ipv4_mapped
    return parsed


def endpoint_ips(url, local):
    parts = urlsplit(url)
    try:
        literal = address(parts.hostname)
    except ValueError:
        if local:
            raise ValueError("local smoke only accepts literal loopback addresses") from None
        if parts.hostname.split(".")[-1] == "localhost":
            raise ValueError("remote acceptance rejects localhost")
        port = parts.port or (443 if parts.scheme == "https" else 80)
        ips = {address(result[4][0]) for result in socket.getaddrinfo(parts.hostname, port, type=socket.SOCK_STREAM)}
    else:
        ips = {literal}
    if not ips or any(ip.is_loopback != local or ip.is_unspecified or ip.is_multicast or ip.is_link_local for ip in ips):
        raise ValueError("endpoints must be literal loopback for smoke or distinct non-loopback hosts for remote")
    return ips


def verify_addresses(workers, local, allow_plaintext):
    used = set()
    resolved = {}
    for worker in workers:
        for url in (worker.endpoint, worker.ops):
            require_endpoint_tls(url, local, allow_plaintext)
        worker_ips = endpoint_ips(worker.endpoint, local)
        ops_ips = endpoint_ips(worker.ops, local)
        if not local and (used & (worker_ips | ops_ips) or not worker_ips & ops_ips):
            raise ValueError("Worker hosts share a resolved address or operations cannot be bound to the Worker")
        used.update(worker_ips | ops_ips)
        resolved[worker.node] = {"api": sorted(map(str, worker_ips)), "ops": sorted(map(str, ops_ips))}
    return resolved


def require_endpoint_tls(url, local, allow_plaintext):
    if not local and not allow_plaintext and not url.startswith("https://"):
        raise ValueError("HTTPS is required unless --allow-plaintext is explicit")


def add_store_tls_options(parser):
    parser.add_argument("--store-ca-file", type=Path, help="PEM roots for the worldctl store connection")
    parser.add_argument("--store-cert-file", type=Path, help="PEM worldctl store client certificate")
    parser.add_argument("--store-key-file", type=Path, help="PEM worldctl store client private key")


def store_tls_arguments(args, origins):
    files = {"store-ca-file": args.store_ca_file, "store-cert-file": args.store_cert_file,
             "store-key-file": args.store_key_file}
    if not any(files.values()):
        return ()
    if not origins or any(not origin.startswith("https://") for origin in origins):
        raise ValueError("store TLS options require HTTPS authority origins")
    if (args.store_cert_file is None) != (args.store_key_file is None):
        raise ValueError("provide both --store-cert-file and --store-key-file")
    cli = []
    for flag, path in files.items():
        if path is not None:
            path = path.resolve()
            if not path.is_file():
                raise ValueError(f"--{flag} must identify a regular file")
            cli.extend(("-" + flag, str(path)))
    return tuple(cli)


def configure_store_audit(args, workers):
    if (args.worldctl is None) != (args.store is None):
        raise ValueError("--worldctl and --store must be supplied together")
    if args.worldctl is None:
        store_tls_arguments(args, ())
        return None
    worldctl = args.worldctl.resolve()
    if not worldctl.is_file() or not os.access(worldctl, os.X_OK):
        raise ValueError("--worldctl must identify an executable")
    endpoints = {}
    worker_endpoints = {url for worker in workers for url in (worker.endpoint, worker.ops)}
    for raw in args.store.split(","):
        url = base_url(raw)
        if url in endpoints or url in worker_endpoints:
            raise ValueError("store origins must be distinct from each other and from Worker endpoints")
        require_endpoint_tls(url, args.local_smoke, args.allow_plaintext)
        endpoints[url] = sorted(map(str, endpoint_ips(url, args.local_smoke)))
    return StoreAudit(worldctl, endpoints, store_tls_arguments(args, endpoints))


def request(endpoint, path, token=None, value=None, limit=HTTP_LIMIT, timeout=5, *, error_codes=()):
    headers = {}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    body = None
    if value is not None:
        body = json.dumps(value).encode()
        headers["Content-Type"] = "application/json"
    try:
        with OPENER.open(Request(endpoint + path, data=body, headers=headers), timeout=timeout) as response:
            if response.status != 200:
                raise AcceptanceHTTPStatus(endpoint, path, response.status)
            raw = response.read(limit + 1)
    except HTTPError as err:
        code = None
        try:
            if error_codes:
                raw = err.read(4097)
                if len(raw) <= 4096:
                    payload = json.loads(raw)
                    candidate = payload.get("code") if isinstance(payload, dict) else None
                    if isinstance(candidate, str) and candidate in error_codes:
                        code = candidate
        except (HTTPException, OSError, ValueError):
            pass
        finally:
            err.close()
        # Only retain an explicitly allowed code from the untrusted body.
        raise AcceptanceHTTPStatus(endpoint, path, err.code, code) from None
    if len(raw) > limit:
        raise ValueError(f"{endpoint}{path} exceeded the response limit")
    return raw


def scan_mesh(mesh, workers):
    expected = {item["node"]: (item["cell"], item["bounds"], item.get("zone", "")) for item in mesh["assignments"]}
    previous = None
    for worker in workers:
        request(worker.endpoint, "/readyz", limit=4096)
        local = json.loads(request(worker.endpoint, "/internal/v3/load", mesh["secret"], {}))
        if local.get("Cell") != worker.cell:
            raise ValueError(f"{worker.node}: direct endpoint serves the wrong Cell")
        discovery = json.loads(request(worker.endpoint, "/internal/v3/discover", mesh["secret"], {}))
        topology = discovery["topology"]
        if topology.get("durable_sticky_ownership", False) is not False:
            raise ValueError(f"{worker.node}: live sticky ownership is incompatible with the geometry-following witness")
        active = topology.get("assignments", [])
        if (not isinstance(topology.get("version"), int) or topology["version"] < 1
                or topology.get("bounds") != mesh["bounds"] or len(active) != len(workers)
                or {item["node"]: (item["cell"], item["bounds"], item.get("zone", "")) for item in active} != expected):
            raise ValueError(f"{worker.node}: live topology does not match the test configuration")
        members = discovery.get("members", [])
        # A fixed, isolated test world keeps the bot's discovered Spawn routes
        # inside the addresses the operator explicitly listed.
        if len(members) != len(workers):
            raise ValueError("test mesh has extra or missing registered Workers")
        members_by_node = {item["node"]: item for item in members}
        for selected in workers:
            member = members_by_node.get(selected.node, {})
            if (member.get("cell") != selected.cell or base_url(member.get("endpoint")) != selected.endpoint
                    or not isinstance(member.get("incarnation"), str) or not member["incarnation"]):
                raise ValueError(f"{selected.node}: live membership does not match the direct endpoint")
        snapshot = {
            "topology_version": topology["version"],
            "members": [{"node": selected.node, "cell": selected.cell, "endpoint": selected.endpoint,
                         "incarnation": members_by_node[selected.node]["incarnation"]} for selected in workers],
        }
        if previous is not None and previous != snapshot:
            raise ValueError("direct endpoints disagree on the current membership")
        previous = snapshot
    return previous


def verify_metrics_identity(text, expected, required):
    lines = [line for line in text.split("\n") if WORKER_INFO_SERIES.match(line)]
    node = expected["node"]
    if not lines:
        if required:
            raise WorkerIdentityError(f"{node}: missing Worker identity metric")
        return False
    sample = WORKER_INFO_SAMPLE.fullmatch(lines[0]) if len(lines) == 1 else None
    if sample is None:
        raise WorkerIdentityError(f"{node}: invalid Worker identity metric")
    labels = sample[1].strip(" \t")
    fields = {}
    offset = 0
    while offset < len(labels):
        label = WORKER_INFO_LABEL.match(labels, offset)
        if label is None or label[1] in fields:
            raise WorkerIdentityError(f"{node}: invalid Worker identity labels")
        fields[label[1]] = re.sub(r"\\([n\"\\])", lambda match: PROMETHEUS_ESCAPES[match[1]], label[2])
        offset = label.end()
    if fields.keys() != WORKER_IDENTITY_FIELDS:
        raise WorkerIdentityError(f"{node}: incomplete or unexpected Worker identity labels")
    if fields != expected:
        raise WorkerIdentityError(f"{node}: metrics identity does not match the registered Worker")
    return True


def sample_metrics(workers, output, label, identities, require_identity):
    samples = {}
    verified = []
    for worker in workers:
        text = request(worker.ops, "/metrics", limit=METRICS_RESPONSE_LIMIT).decode()
        if verify_metrics_identity(text, identities[worker.node], require_identity):
            verified.append(worker.node)
        (output / f"{worker.node}-{label}.prom").write_text(text)
        counts = {}
        for line in text.splitlines():
            name, _, value = line.partition(" ")
            if name in COUNTERS:
                if name in counts:
                    raise ValueError(f"{worker.node}: repeated Worker metric {name}")
                counts[name] = int(value)
        if counts.keys() != set(COUNTERS) or any(value < 0 for value in counts.values()):
            raise ValueError(f"{worker.node}: diagnostic endpoint is missing Worker counters")
        samples[worker.node] = counts
    return samples, verified


def cell_center(bounds):
    point = {}
    for axis in "XY":
        low, high = bounds["Min"][axis], bounds["Max"][axis]
        value = low + (high - low) / 2
        if not math.isfinite(value) or not low <= value < high:
            raise ValueError("cannot select an interior point for the handoff witness")
        point[axis] = value
    return point


def positive_int(value):
    return type(value) is int and value > 0


def valid_point(value):
    return (isinstance(value, dict) and value.keys() == {"X", "Y"}
            and all(type(axis) is int or (type(axis) is float and math.isfinite(axis)) for axis in value.values()))


def inspect_witness(audit, mesh, entity, receipt_id, worker, epoch, position):
    command = [
        str(audit.worldctl), "inspect-operations", "-world", mesh["world"], "-space", mesh["space"],
        "-store", ",".join(audit.endpoints), "-entity", str(entity), "-operation", receipt_id, "-timeout", "5s",
        *audit.tls_args,
    ]
    try:
        inspected = subprocess.run(command, env=proxyless_env(), capture_output=True, timeout=7)
    except subprocess.TimeoutExpired:
        raise ValueError("worldctl could not inspect the durable witness within the deadline") from None
    if inspected.returncode != 0:
        raise ValueError(f"worldctl inspect-operations exited with status {inspected.returncode}")
    if len(inspected.stdout) > STORE_AUDIT_LIMIT:
        raise ValueError("worldctl audit response exceeded its budget")
    row = json.loads(inspected.stdout)
    if (not isinstance(row, dict) or row.keys() != AUDIT_RECORD_FIELDS
            or not positive_int(row["entity"]) or row["entity"] != entity
            or row["node"] != worker.node or row["cell"] != worker.cell
            or not positive_int(row["epoch"]) or row["epoch"] != epoch
            or row["deleted"] is not False or not valid_point(row["position"]) or row["position"] != position
            or not valid_point(row["velocity"])
            or any(not positive_int(row[key]) for key in ("version", "view_version", "record_revision"))):
        raise ValueError("worldctl did not return the expected live witness authority and position")
    receipts = row.get("receipts")
    if (not isinstance(receipts, list) or len(receipts) != 1 or not isinstance(receipts[0], dict)
            or receipts[0].get("id") != receipt_id):
        raise ValueError("worldctl did not return the exact witness receipt key")
    return row, receipts[0]


def witness(mesh, workers, output, audit=None):
    source, target = workers[:2]
    assignments = {item["node"]: item["bounds"] for item in mesh["assignments"]}
    start, finish = (cell_center(assignments[worker.node]) for worker in (source, target))
    token = mesh["client_token"]
    old = json.loads(request(source.endpoint, "/v1/spawn", token, {"Kind": "acceptance-witness", "Position": start}))
    entity = old["entity"]
    if (not positive_int(entity) or old.get("node") != source.node or old.get("cell") != source.cell
            or not positive_int(old.get("epoch"))):
        raise ValueError("witness spawn did not establish the expected source authority")
    operation = {
        "id": "acceptance-" + uuid4().hex,
        "command": {"Target": entity, "Kind": 1, "Vector": finish},
    }
    result = {"entity": entity, "source_node": source.node, "source_cell": source.cell, "source_epoch": old["epoch"],
              "command_id": operation["id"]}
    path = output / "witness.json"
    save_json(path, result)
    if audit is not None:
        receipt_id = "command:" + operation["id"]
        before, receipt = inspect_witness(audit, mesh, entity, receipt_id, source, old["epoch"], start)
        if receipt != {"id": receipt_id, "found": False} or receipt.get("found") is not False:
            raise ValueError("witness command receipt already exists or has invalid absence metadata")
        result["store_receipt"] = {"world": mesh["world"], "space": mesh["space"], "before": before}
        save_json(path, result)
    started = time.monotonic_ns()
    new = json.loads(request(source.endpoint, "/v2/command", token, operation))
    elapsed = time.monotonic_ns() - started
    if (not positive_int(new.get("entity")) or new["entity"] != entity
            or new.get("node") != target.node or new.get("cell") != target.cell
            or not positive_int(new.get("epoch")) or new["epoch"] != old["epoch"] + 1):
        raise ValueError("handoff did not commit the expected target authority and newer Epoch")
    result.update(target_node=target.node, target_cell=target.cell, target_epoch=new["epoch"],
                  handoff_round_trip_ns=elapsed)
    save_json(path, result)
    deadline = time.monotonic() + 5
    while True:
        views = json.loads(request(source.endpoint, "/v1/query", token, {"Min": finish, "Max": finish}))
        visible = [view for view in views or [] if view["ID"] == entity]
        if len(visible) == 1 and visible[0]["Position"] == finish:
            result["observed_from_source"] = finish
            save_json(path, result)
            break
        if time.monotonic() >= deadline:
            raise ValueError("source ingress did not see the migrated entity at its target")
        time.sleep(0.05)
    if audit is not None:
        after, receipt = inspect_witness(audit, mesh, entity, receipt_id, target, new["epoch"], finish)
        if (receipt.keys() != APPLIED_RECEIPT_FIELDS or receipt["found"] is not True or receipt["outcome"] != "applied"
                or receipt["owner"] != target.node or not positive_int(receipt["epoch"])
                or receipt["epoch"] != new["epoch"] or not positive_int(receipt["revision"])
                or not before["record_revision"] < receipt["revision"] <= after["record_revision"]
                or any(not positive_int(receipt[key]) or receipt[key] != after[key]
                       or after[key] != before[key] + 1 for key in ("version", "view_version"))):
            raise ValueError("witness has no matching applied durable receipt at the target Epoch")
        result["store_receipt"]["after"] = after
        save_json(path, result)
    return result


def save_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def scrub(blob, mesh):
    tokens = [mesh.get(key) for key in ("secret", "client_token", "admin_token")]
    for token in sorted({value for value in tokens if value}, key=len, reverse=True):
        blob = blob.replace(token.encode(), b"[REDACTED]")
        blob = blob.replace(json.dumps(token)[1:-1].encode(), b"[REDACTED]")
    return blob


def proxyless_env():
    return {key: value for key, value in os.environ.items()
            if key.lower() not in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}}


def run_bot(args, workers, mesh, output):
    command = [
        str(args.bot), "-mesh", str(args.mesh), "-worlds", ",".join(w.endpoint for w in workers),
        "-scenario", args.scenario, "-distribution", args.distribution,
        "-entities", str(args.entities), "-observers", str(args.observers), "-movers", str(args.movers),
        "-seed", str(args.seed),
    ]
    if args.samples is None:
        command.extend(("-duration", f"{go_duration_ns(args.duration or '3s')}ns"))
    else:
        command.extend(("-samples", str(args.samples)))
    if args.round_interval is not None:
        command.extend(("-round-interval", f"{go_duration_ns(args.round_interval)}ns"))
    if args.batch_aoi:
        command.append("-batch-aoi")
    if getattr(args, "balanced_crossing", False):
        command.append("-balanced-crossing")
    if args.scenario == "mmo":
        command.extend(("-parallelism", str(args.parallelism)))
    try:
        job = subprocess.run(command, env=proxyless_env(), capture_output=True, timeout=args.timeout)
    except subprocess.TimeoutExpired as err:
        (output / "report.json").write_bytes(scrub(err.stdout or b"", mesh))
        (output / "bot.log").write_bytes(scrub(err.stderr or b"", mesh))
        raise ValueError("bot exceeded the run timeout") from None
    (output / "report.json").write_bytes(scrub(job.stdout, mesh))
    (output / "bot.log").write_bytes(scrub(job.stderr, mesh))
    return job.returncode


def requested_workload(args, mesh):
    tick = mesh.get("tick_interval")
    if type(tick) is not int or tick <= 0:
        raise ValueError("mesh needs a positive integer tick_interval in nanoseconds")
    duration = go_duration_ns(args.duration or "3s") if args.samples is None else 0
    interval = go_duration_ns(args.round_interval) if args.round_interval is not None else 0
    if interval > 3600 * 10**9:
        raise ValueError("round-interval must be at most one hour")
    slot = interval or tick
    return {
        "scenario": args.scenario,
        "distribution": args.distribution,
        "entities_requested": args.entities,
        "entities_spawned": args.entities,
        "observers": args.observers,
        "movers": args.movers,
        "seed": args.seed,
        "batch_aoi": args.batch_aoi,
        "balanced_crossing": getattr(args, "balanced_crossing", False),
        "parallelism": args.parallelism,
        "tick_interval_ns": tick,
        "duration_requested_ns": duration,
        "round_interval_ns": interval,
        "rounds_requested": args.samples if args.samples is not None else (duration + slot - 1) // slot,
    }


def report_attempts(operations, name):
    row = operations.get(name, {})
    attempts = row.get("attempts", 0) if isinstance(row, dict) else None
    if type(attempts) is not int or attempts < 0:
        raise ValueError(f"bot report has an invalid {name} attempt count")
    return attempts


def validate_report(expected, workers, output, code):
    if code != 0:
        raise ValueError(f"bot exited with status {code}")
    report = json.loads((output / "report.json").read_text())
    if not isinstance(report, dict):
        raise ValueError("bot report must be a JSON object")
    defaults = {"parallelism": 1, "batch_aoi": False, "balanced_crossing": False,
                "round_interval_ns": 0, "duration_requested_ns": 0}
    fields = {**expected, "backend": "mesh", "world_nodes": len(workers), "ingress_endpoints": len(workers)}
    for field, wanted in fields.items():
        observed = report.get(field, defaults.get(field))
        if type(observed) is not type(wanted) or observed != wanted:
            raise ValueError(f"bot report {field} does not match requested workload")

    requested, completed = expected["rounds_requested"], report["rounds_completed"]
    duration, interval = expected["duration_requested_ns"], expected["round_interval_ns"]
    if type(completed) is not int or not 0 <= completed <= requested:
        raise ValueError("bot report has an invalid completed-round count")
    if not interval and (completed == 0 or (duration == 0 and completed != requested)):
        raise ValueError("bot did not complete the requested minimum workload")
    setup, work = report.get("setup"), report.get("workload")
    if not isinstance(setup, dict) or not isinstance(work, dict):
        raise ValueError("bot report must contain setup and workload measurements")
    begin, end = (report.get(f"workload_{side}_unix_ns") for side in ("started", "ended"))
    elapsed = work.get("elapsed_ns")
    slot = interval or expected["tick_interval_ns"]
    if (type(begin) is not int or type(end) is not int or type(elapsed) is not int
            or begin <= 0 or elapsed <= 0 or end - begin != elapsed):
        raise ValueError("bot report has an invalid workload window")
    if not interval:
        minimum_elapsed = duration if completed < requested else (requested - 1) * slot
        if elapsed < minimum_elapsed:
            raise ValueError("bot workload ended before its last scheduled round or duration")
    if any(type(phase.get("errors")) is not int or phase["errors"] != 0 for phase in (setup, work)):
        raise ValueError("bot report contains setup or workload errors")
    operations = work.get("operations")
    if not isinstance(operations, dict):
        raise ValueError("bot report has invalid workload operation counts")

    started = completed
    if interval:
        schedule = report.get("round_schedule")
        started = schedule.get("started") if isinstance(schedule, dict) else None
        if type(started) is not int or not completed <= started <= requested:
            raise ValueError("bot report has an invalid started-round count")
    if expected["scenario"] == "mmo":
        exact_per_round = {"input": expected["movers"], "observe": expected["observers"]}
        counts = {name: report_attempts(operations, name) for name in exact_per_round}
    else:
        exact_per_round = {"camera": expected["observers"]}
        counts = {"camera": sum(report_attempts(operations, f"camera_lod{zoom}") for zoom in range(3))}
        # The first completed round can launch each troop. Later rounds
        # only launch troops whose previous march already arrived.
        marches = report_attempts(operations, "march")
        if not (expected["movers"] if completed else 0) <= marches <= expected["movers"] * started:
            raise ValueError("bot report march attempts do not match the offered troops")
    for name, per_round in exact_per_round.items():
        if not completed * per_round <= counts[name] <= started * per_round:
            raise ValueError(f"bot report {name} attempts do not match the offered rounds")
    return report


def record_schedule(output, expected, args):
    report_issue = None
    try:
        report = json.loads((output / "report.json").read_text())
    except (OSError, ValueError):
        report = None
    if not isinstance(report, dict):
        report = {}
        report_issue = "bot report unavailable or malformed"
    summary = summarize_bot_schedule(report, args.samples, args.max_bot_start_lag_ms)
    for field in ("round_interval_ns", "duration_requested_ns"):
        summary[f"expected_{field}"] = expected[field]
        if summary[field] != expected[field]:
            summary["failures"].append(f"{field} did not match the requested schedule")
    if report_issue:
        summary["failures"].append(report_issue)
    save_json(output / "bot-schedule.json", summary)
    return summary


def accept(args, mesh, reference, workers):
    local = args.local_smoke
    if mesh.get("durable_sticky_ownership", False) is not False:
        raise ValueError("sticky ownership is incompatible with the geometry-following witness")
    expected = requested_workload(args, mesh)
    audit = configure_store_audit(args, workers)
    ips = verify_addresses(workers, local, args.allow_plaintext)
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    summary = {
        "status": "started",
        "started_at": utcnow(),
        "mode": "loopback_smoke" if local else "operator_attested_hosts",
        "world": mesh["world"], "space": mesh["space"],
        "inventory_reference": reference,
        "parallelism": args.parallelism,
        "requested_workload": expected,
        "workers": [{"node": w.node, "cell": w.cell, "endpoint": w.endpoint, "ops": w.ops,
                     "host_id": w.host_id, "resolved": ips[w.node]} for w in workers],
    }
    path = output / "acceptance.json"
    if audit is not None:
        summary["store_audit"] = {"method": "worldctl inspect-operations", "resolved_origins": audit.endpoints}
    save_json(path, summary)
    try:
        before = scan_mesh(mesh, workers)
        summary["preflight"] = before
        identities = {member["node"]: {"world": mesh["world"], "space": mesh["space"],
                                      "node": member["node"], "cell": member["cell"],
                                      "incarnation": member["incarnation"]} for member in before["members"]}
        require_identity = bool(args.tick_sample_ms)
        identity_evidence = {"required": require_identity}
        summary["metrics_identity"] = identity_evidence
        initial, identity_evidence["verified_before"] = sample_metrics(workers, output, "before", identities, require_identity)
        diagnostics = {worker.node: worker.ops for worker in workers}
        identity_errors = {}

        def fetch_metrics(node):
            raw = request(diagnostics[node], "/metrics", limit=METRICS_RESPONSE_LIMIT, timeout=1)
            try:
                verify_metrics_identity(raw.decode(), identities[node], True)
            except WorkerIdentityError as err:
                identity_errors.setdefault(node, str(err))
                raise
            return raw

        schedule_failures = []
        try:
            with ExitStack() as sampling:
                if require_identity:
                    sampling.enter_context(collect_worker_ticks(
                        output / "worker-ticks.jsonl", diagnostics, args.tick_sample_ms, fetch_metrics,
                        lambda err: scrub(str(err).encode(), mesh).decode(),
                    ))
                code = run_bot(args, workers, mesh, output)
        finally:
            if expected["round_interval_ns"]:
                schedule = record_schedule(output, expected, args)
                schedule_failures = schedule["failures"]
                summary["bot_schedule"] = {"summary": "bot-schedule.json", "failures": schedule_failures}
        report = validate_report(expected, workers, output, code)
        gate_failures = []
        cadence_incomplete = []
        if require_identity:
            cadence = write_worker_cadence(output, report, diagnostics, args.tick_sample_ms, args.min_worker_tick_hz)
            summary["worker_cadence"] = {"summary": "worker-cadence.json", "samples": "worker-ticks.jsonl"}
            summary["worker_cadence"]["identity_errors"] = identity_errors
            cadence_incomplete = [f"{node}: {result['issue']}" for node, result in cadence["workers"].items()
                                  if result["status"] != "measured"]
            if "gate" in cadence:
                summary["worker_cadence"]["gate"] = cadence["gate"]
                gate_failures = cadence["gate"]["failures"]
        summary["witness"] = witness(mesh, workers, output, audit)
        final, identity_evidence["verified_after"] = sample_metrics(workers, output, "after", identities, require_identity)
        summary["postflight"] = scan_mesh(mesh, workers)
        if summary["postflight"] != before:
            raise ValueError("topology or Worker incarnation changed during the run")
        delta = {node: {name: final[node][name] - counters[name] for name in COUNTERS}
                 for node, counters in initial.items()}
        if any(counters["dwe_world_ticks_total"] <= 0 or min(counters.values()) < 0 for counters in delta.values()):
            raise ValueError("Worker metrics stopped advancing or counters reset during the run")
        summary.update(counter_deltas=delta, rounds_completed=report["rounds_completed"])
        if identity_errors:
            raise WorkerIdentityError(f"Worker cadence identity check failed ({', '.join(identity_errors.values())})")
        if schedule_failures:
            raise ValueError(f"Bot schedule gate failed ({', '.join(schedule_failures)}), see {output / 'bot-schedule.json'}")
        if gate_failures:
            raise ValueError(f"Worker Tick gate failed ({', '.join(gate_failures)}), see {output / 'worker-cadence.json'}")
        if cadence_incomplete:
            raise ValueError(f"Worker cadence evidence unavailable ({', '.join(cadence_incomplete)})")
        summary["status"] = "passed"
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as err:
        summary.update(status="failed", error=scrub(str(err).encode(), mesh).decode())
        raise
    finally:
        summary["finished_at"] = utcnow()
        save_json(path, summary)
    print(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--mesh", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--execute-remote", action="store_true", help="allow network use and test-world writes")
    mode.add_argument("--local-smoke", action="store_true", help="run only against literal loopback addresses")
    parser.add_argument("--test-world", help="explicitly confirm the disposable world ID to write")
    parser.add_argument("--output", type=Path, help="new private directory")
    parser.add_argument("--bot", type=Path, help="built cmd/bot executable")
    parser.add_argument("--worldctl", type=Path, help="built cmd/worldctl executable for the optional read-only witness receipt audit")
    parser.add_argument("--store", help="comma-separated authority origins for the receipt audit, requires --worldctl")
    add_store_tls_options(parser)
    parser.add_argument("--allow-plaintext", action="store_true", help="allow HTTP on explicitly trusted private links")
    parser.add_argument("--scenario", choices=("mmo", "slg"), default="mmo")
    parser.add_argument("--distribution",
                        help="MMO: uniform, walk, cross, cross-all, hotspot; SLG: pan, zoom, arrivals, war")
    parser.add_argument("--entities", type=int, default=48)
    parser.add_argument("--observers", type=int, default=8)
    parser.add_argument("--movers", type=int, default=8)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--batch-aoi", action="store_true")
    parser.add_argument("--balanced-crossing", action="store_true", help="offer MMO cross-all crossings in both directions")
    parser.add_argument("--parallelism", type=int, default=1,
                        help="maximum concurrent MMO inputs or observations per phase (1–256)")
    schedule = parser.add_mutually_exclusive_group()
    schedule.add_argument("--duration")
    schedule.add_argument("--samples", type=int)
    parser.add_argument("--round-interval", help="positive Go duration between offered rounds, independent of the Worker Tick")
    parser.add_argument("--max-bot-start-lag-ms", type=int, help="maximum allowed start lag with --round-interval")
    parser.add_argument("--timeout", type=int, default=180)
    add_tick_arguments(parser)
    args = parser.parse_args()
    try:
        validate_tick_arguments(args)
        if args.max_bot_start_lag_ms is not None and (
            args.round_interval is None or not 0 <= args.max_bot_start_lag_ms <= 3_600_000
        ):
            raise ValueError("--max-bot-start-lag-ms requires --round-interval and must be between 0 and 3600000")
    except ValueError as err:
        parser.error(str(err))
    args.mesh = args.mesh.resolve()
    if args.distribution is None:
        args.distribution = "cross" if args.scenario == "mmo" else "pan"
    if args.balanced_crossing and (args.scenario, args.distribution) != ("mmo", "cross-all"):
        parser.error("--balanced-crossing requires --scenario mmo --distribution cross-all")
    mesh = {}
    try:
        mesh, reference, workers = configured(args.mesh, args.manifest, args.local_smoke)
        if not args.execute_remote and not args.local_smoke:
            print("Manifest syntax and distinct declared host identities validated offline.")
            return
        if args.test_world != mesh["world"] or args.output is None or args.bot is None:
            raise ValueError("execution requires --test-world matching the config, --output and --bot")
        args.bot = args.bot.resolve()
        if not args.bot.is_file() or not os.access(args.bot, os.X_OK):
            raise ValueError("--bot must identify an executable")
        if not 1 <= args.parallelism <= 256 or (args.scenario != "mmo" and args.parallelism != 1):
            raise ValueError("parallelism must be between 1 and 256, and values above 1 require MMO")
        if (min(args.entities, args.observers, args.movers, args.timeout) < 1 or args.movers > args.entities
                or (args.scenario == "mmo" and args.observers > args.entities)
                or (args.samples is not None and args.samples < 1)):
            raise ValueError("expected positive workload counts and timeout within the entity count")
        os.umask(0o077)
        accept(args, mesh, reference, workers)
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError) as err:
        parser.exit(1, "acceptance: " + scrub(str(err).encode(), mesh).decode() + "\n")


if __name__ == "__main__":
    main()
