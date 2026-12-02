#!/usr/bin/env python3
"""Measure client and durable state recovery after an operator stops a test Worker."""

import argparse
import base64
from dataclasses import dataclass
from datetime import UTC, datetime
import errno
import hashlib
import json
import math
import os
from pathlib import Path
import socket
import ssl
import stat
import subprocess
import time
from urllib.error import URLError
from uuid import uuid4

from reconcile_checkpoint_receipts import validate_scope
from remote_acceptance import (
    AcceptanceHTTPStatus, add_store_tls_options, base_url, cell_center, endpoint_ips, request, save_json, scrub,
    store_tls_arguments, utcnow,
)


ZERO = {"X": 0, "Y": 0}
TEMPORARY_STATUS = {502, 503, 504}
UNREACHABLE_ROUTE = {errno.EHOSTUNREACH, errno.EHOSTDOWN, errno.ENETUNREACH, errno.ENETDOWN}
SESSION_BUSY = "session_busy"
GATEWAY_ERROR_CODES = ("conflict", "join_claim_required", "resync_required", SESSION_BUSY, "session_exhausted", "unavailable")
SNAPSHOT_STATE = ("entity", "deleted", "version", "view_version", "position", "velocity")
AUDIT_FIELDS = {*SNAPSHOT_STATE, "node", "cell", "epoch", "record_revision", "receipts"}
RECEIPT_FIELDS = {"id", "found", "revision", "outcome", "owner", "epoch", "version", "view_version"}


def read_private(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as handle:
        mode = os.fstat(handle.fileno()).st_mode
        if not stat.S_ISREG(mode) or mode & 0o077:
            raise ValueError(f"{path.name} must be a private regular file")
        data = handle.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"{path.name} exceeds the input size limit")
    return data


def operation_id(actor, input_id):
    return "command:mmo:" + hashlib.sha256(f"input:{actor}:{input_id}".encode()).hexdigest()


def positive_int(value):
    return type(value) is int and value > 0


def audit_session_receipts(mesh, quorum, session, owner, read, *, after_revision=0):
    scope = {"world": mesh["world"], "space": mesh["space"]}
    if session["scope"] != scope or not positive_int(session["entity"]) or len(session["input_ids"]) != 2:
        raise ValueError("unexpected Gateway session scope")
    player = session["entity"]
    keys = tuple((player, operation_id(player, input_id)) for input_id in session["input_ids"])
    selections = tuple(argument for entity, key in keys for argument in ("-receipt", f"{entity}:{key}"))
    members = quorum["member_ids"]
    if len(members) not in (2, 3) or len(set(members.values())) != len(members):
        raise ValueError("Gateway receipt verification requires the original voting majority")
    snapshots, matched = {}, None
    for endpoint, member in members.items():
        probe = read(endpoint, selections)
        if probe.get("member_id") != member:
            raise ValueError("Gateway receipt read used a different original voter")
        entries = validate_scope(probe, "Gateway receipt inspection", after_revision)
        if ({key: probe[key] for key in scope} != scope or probe["cluster_id"] != quorum["cluster_id"]
                or tuple(entries) != keys):
            raise ValueError("Gateway receipt read came from a different scope, cluster or selection")
        walk, hold = entries.values()
        if (not all(row["found"] and row["outcome"] == "applied" and row["owner"] == owner for row in (walk, hold))
                or walk["epoch"] != hold["epoch"] or not after_revision < walk["revision"] < hold["revision"]):
            raise ValueError("Gateway input acknowledgements lack ordered applied receipts at the expected authority")
        if matched is not None and entries != matched:
            raise ValueError("independent voters returned different Gateway receipts")
        matched = entries
        snapshots[endpoint] = probe
    return snapshots


def inspect(args, mesh, player, ids):
    cmd = [str(args.worldctl), "inspect-operations", "-world", mesh["world"],
           "-space", mesh["space"], "-store", ",".join(args.store), "-entity", str(player),
           "-timeout", "5s", *args.store_tls_args]
    if mesh.get("sticky_motion_pages") is True:
        cmd.append("-sticky-motion-pages")
    for input_id in ids:
        cmd.extend(("-operation", operation_id(player, input_id)))
    try:
        result = subprocess.run(cmd, capture_output=True, timeout=7, check=False)
    except subprocess.TimeoutExpired:
        raise ValueError("worldctl could not read the bounded audit snapshot in time") from None
    if result.returncode != 0:
        raise ValueError(f"worldctl inspect-operations exited with status {result.returncode}")
    if len(result.stdout) > 64 << 10:
        raise ValueError("worldctl audit response exceeded its budget")
    row = json.loads(result.stdout)
    if (not isinstance(row, dict) or row.keys() != AUDIT_FIELDS
            or any(not isinstance(row[key], dict) or row[key].keys() != ZERO.keys()
                   for key in ("position", "velocity"))
            or not isinstance(row["receipts"], list)
            or any(not isinstance(item, dict) or item.keys() - RECEIPT_FIELDS for item in row["receipts"])
            or row.get("entity") != player or not positive_int(row.get("record_revision"))
            or not positive_int(row.get("epoch")) or not positive_int(row.get("view_version"))
            or not positive_int(row.get("version")) or row.get("deleted") is not False
            or [item.get("id") for item in row["receipts"]] != [operation_id(player, name) for name in ids]):
        raise ValueError("worldctl did not return a live entity and the requested exact receipt keys")
    return row


def audit_counts(before, after):
    original = before["receipts"][:-1]
    candidates = after["receipts"][:-1]
    retained = sum(old == new for old, new in zip(original, candidates))
    lost = sum(row.get("found") is False for row in candidates)
    return {"acknowledged_before": len(original), "retained": retained,
            "lost": lost, "changed": len(original) - retained - lost}


def verify_cutover(before, after, successor):
    counts = audit_counts(before, after)
    if counts["lost"] or counts["changed"]:
        raise ValueError("an acknowledged pre-fault receipt was lost or changed")
    if (after["node"] != successor or after["cell"] != before["cell"]
            or after["epoch"] != before["epoch"] + 1 or after["record_revision"] <= before["record_revision"]
            or any(after[key] != before[key] for key in SNAPSHOT_STATE)):
        raise ValueError("expected successor did not preserve entity state at the next Epoch")
    resumed = after["receipts"][-1]
    if (resumed.get("found") is not True or resumed.get("outcome") != "applied"
            or resumed.get("owner") != successor or resumed.get("epoch") != after["epoch"]
            or not positive_int(resumed.get("revision"))
            or not before["record_revision"] < resumed["revision"] <= after["record_revision"]):
        raise ValueError("fresh input has no applied receipt at the successor Epoch")


def verify_initial(before, source, cell):
    if (before["node"] != source or before["cell"] != cell or before["velocity"] != ZERO
            or before["receipts"][-1].get("found") is not False):
        raise ValueError("pre-fault state does not bind the original owner and fresh input ID")
    for receipt in before["receipts"][:-1]:
        if (receipt.get("found") is not True or receipt.get("outcome") != "applied"
                or receipt.get("owner") != source or receipt.get("epoch") != before["epoch"]
                or not positive_int(receipt.get("revision")) or receipt["revision"] > before["record_revision"]):
            raise ValueError("a pre-fault input acknowledgement has no matching durable receipt")


def verify_gateway_scope(endpoint, token, mesh, timeout):
    scope = json.loads(request(endpoint, "/v1/scope", token, limit=4096, timeout=timeout))
    if scope != {"world": mesh["world"], "space": mesh["space"]}:
        raise ValueError("gateway scope does not match the requested test world and space")
    return scope


def preflight(endpoint, mesh, node, cell, expected_owner, timeout):
    request(endpoint, "/readyz", limit=4096, timeout=timeout)
    result = json.loads(request(endpoint, "/internal/v3/discover", mesh["secret"], {},
                                limit=1 << 20, timeout=timeout))
    topology = result["topology"]
    selected = [item for item in topology["assignments"] if item["cell"] == cell]
    members = [item for item in result["members"] if item["node"] == node and item["cell"] == cell]
    owner = selected[0]["node"] if len(selected) == 1 else None
    if (owner != expected_owner or len(members) != 1 or base_url(members[0]["endpoint"]) != endpoint
            or not isinstance(members[0].get("incarnation"), str) or not members[0]["incarnation"]
            or not positive_int(topology.get("version")) or topology["bounds"] != mesh["bounds"]):
        raise ValueError(f"{node}: direct endpoint does not establish the expected active layout and incarnation")
    return {"topology_version": topology["version"], "incarnation": members[0]["incarnation"]}


def fault_marker(path, nonce):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return False
    with os.fdopen(fd, "rb") as handle:
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode) or handle.read(129).strip() != nonce.encode():
            raise ValueError(f"{path.name} must be a regular file carrying this run's fault nonce")
    return True


@dataclass(frozen=True)
class ViewProbe:
    complete: bool
    frame: dict


def timed_probe(call, phase, samples, *, after_permit=False):
    start = time.monotonic_ns()
    code = None
    frame = None
    rejection = None
    try:
        result = call()
        if isinstance(result, ViewProbe):
            frame = result.frame
            result = result.complete
        outcome = "ok" if result is not False else "incomplete"
    except AcceptanceHTTPStatus as err:
        outcome = f"http_{err.status}"
        code = err.code
        if code == SESSION_BUSY:
            # The Gateway did not acquire the session gate or run the handler.
            if not (after_permit and phase in ("view", "fresh_input") and err.status == 429):
                rejection = err
        elif err.status not in TEMPORARY_STATUS:
            rejection = err
    except OSError as err:
        reason = err.reason if isinstance(err, URLError) else err
        if not (isinstance(reason, (TimeoutError, ConnectionError, socket.gaierror, ssl.SSLEOFError))
                or isinstance(reason, OSError) and reason.errno in UNREACHABLE_ROUTE):
            raise
        outcome = "transport_unavailable"
    end = time.monotonic_ns()
    sample = {"phase": phase, "start_ns": start, "end_ns": end, "outcome": outcome}
    if code is not None:
        sample["code"] = code
    if frame is not None:
        sample["frame"] = frame
    print(json.dumps(sample), file=samples, flush=True)
    if rejection is not None:
        raise rejection
    return outcome, end


class Client:
    def __init__(self, gateway, token, actor):
        self.gateway = gateway
        self.token = token
        self.actor = actor
        self.ack = 0
        self.sequence = 0

    def input(self, input_id, velocity, timeout):
        request(self.gateway, "/v1/input", self.token,
                {"id": input_id, "velocity": velocity}, limit=4096, timeout=timeout, error_codes=GATEWAY_ERROR_CODES)

    def observe(self, row, timeout):
        frame = json.loads(request(self.gateway, "/v1/observe", self.token, {"ack": self.ack}, timeout=timeout,
                                   error_codes=GATEWAY_ERROR_CODES))
        sequence = frame["position_sequence"]
        if not positive_int(sequence) or sequence <= self.sequence:
            raise ValueError("original session position sequence reset or did not advance")
        self.sequence = sequence
        reliable = frame.get("reliable")
        safe_frame = {"position_sequence": sequence, "reliable": None, "actor_update": None}
        if reliable is not None:
            ack = reliable["sequence"]
            reset = reliable["reset"]
            if not positive_int(ack) or ack <= self.ack or type(reset) is not bool or (self.ack != 0 and reset):
                raise ValueError("original session reset its acknowledged reliable stream")
            self.ack = ack
            safe_frame["reliable"] = {"sequence": ack, "reset": reset}
        matching = [update for update in frame["positions"] if update["entity"] == self.actor]
        if len(matching) > 1:
            raise ValueError("gateway returned duplicate actor positions")
        if matching:
            update = matching[0]
            point = {"X": update["position"]["x"], "Y": update["position"]["y"]}
            if update["version"] != row["view_version"] or point != row["position"]:
                raise ValueError("gateway did not preserve the held actor version and position")
            safe_frame["actor_update"] = {"entity": update["entity"], "version": update["version"], "position": point}
        return ViewProbe(bool(matching) and self.ack > 0, safe_frame)


def collect_cutover(args, output, nonce, client, before, fresh_input, samples, timeline, verify_armed, *, after_fault=None):
    arm_deadline = time.monotonic() + args.arm_timeout
    while not fault_marker(output / "fault-request", nonce):
        if time.monotonic() >= arm_deadline:
            raise ValueError("operator did not request the armed fault before the deadline")
        time.sleep(min(args.probe_ms / 1000, 0.1))
    if (output / "fault-applied").exists():
        raise ValueError("fault-applied was written before the permit")
    # A delayed operator response must not use evidence from a prior topology.
    source_state, successor_state = verify_armed()
    status, last_view = timed_probe(lambda: client.observe(before, args.request_timeout), "view_before_permit", samples)
    if status != "ok":
        raise ValueError("the established session was not healthy at the fault boundary")
    permit = time.monotonic_ns()
    permit_recorded_at = utcnow()
    timeline.update(fault_permit_ns=permit, last_healthy_view_ns=last_view)
    save_json(output / "fault-permit.json", {"nonce": nonce, "source": args.source, "successor": args.successor,
              "source_endpoint": args.source_endpoint, "successor_endpoint": args.successor_endpoint,
              "source_state": source_state, "successor_state": successor_state, "permit_monotonic_ns": permit,
              "permit_recorded_at": permit_recorded_at})

    deadline = permit + args.recovery_timeout * 1_000_000_000
    def timeout():
        remaining = (deadline - time.monotonic_ns()) / 1_000_000_000
        if remaining <= 0:
            raise ValueError("timed out waiting for direct Worker unavailability and original session recovery")
        return min(remaining, args.request_timeout)

    while True:
        timeout()
        if "operator_applied_observed_ns" not in timeline and fault_marker(output / "fault-applied", nonce):
            timeline["operator_applied_observed_ns"] = time.monotonic_ns()
            if after_fault is not None:
                after_fault()
        if "operator_applied_observed_ns" in timeline and "source_unavailable_ns" not in timeline:
            status, end = timed_probe(
                lambda: request(args.source_endpoint, "/healthz", limit=4096, timeout=timeout()),
                "source_health", samples,
            )
            if status != "ok":
                timeline.update(source_unavailable_ns=end, source_probe_outcome=status)
        if "first_recovered_view_ns" not in timeline:
            status, end = timed_probe(lambda: client.observe(before, timeout()), "view", samples, after_permit=True)
            if status != "ok":
                timeline.setdefault("first_unavailable_view_ns", end)
            elif "source_unavailable_ns" in timeline:
                timeline["first_recovered_view_ns"] = end
            else:
                timeline["last_healthy_view_ns"] = end
        if "source_unavailable_ns" in timeline and "first_recovered_input_ns" not in timeline:
            status, end = timed_probe(lambda: client.input(fresh_input, ZERO, timeout()), "fresh_input", samples,
                                      after_permit=True)
            if status == "ok":
                timeline["first_recovered_input_ns"] = end
            else:
                timeline.setdefault("first_unavailable_input_ns", end)
        if "first_recovered_view_ns" in timeline and "first_recovered_input_ns" in timeline:
            recovered_input, recovered_view = (timeline[name] for name in ("first_recovered_input_ns", "first_recovered_view_ns"))
            if max(recovered_input, recovered_view) > deadline:
                raise ValueError("original session recovery exceeded the deadline")
            return {"client_recovery_upper_bound_ns": max(recovered_input, recovered_view) - permit,
                    "fresh_input_from_permit_ns": recovered_input - permit,
                    "fresh_view_from_permit_ns": recovered_view - permit,
                    "observed_view_gap_ns": recovered_view - timeline["last_healthy_view_ns"]}
        time.sleep(min(args.probe_ms / 1000, timeout()))


def fixture_held_actor(args, mesh, assignment, player, nonce):
    mode = args.fixture_placement
    expected_sticky = mode == "sticky"
    if (not args.local_smoke or not mesh["world"].startswith("dwe-linux-recovery-")
            or (mode not in ("coupled", "sticky"))
            or mesh.get("durable_sticky_ownership", False) is not expected_sticky
            or not isinstance(mesh.get("client_token"), str) or not mesh["client_token"]
            or not positive_int(args.fixture_timer_at_ns) or args.fixture_timer_at_ns <= time.time_ns()):
        raise ValueError("held placement and timer require a matching isolated Linux recovery fixture")
    spatial = assignment
    if expected_sticky:
        center_y = cell_center(assignment["bounds"])["Y"]
        east = [item for item in mesh["assignments"]
                if item["bounds"]["Min"]["X"] == assignment["bounds"]["Max"]["X"]
                and item["bounds"]["Min"]["Y"] <= center_y < item["bounds"]["Max"]["Y"]]
        if len(east) != 1:
            raise ValueError("held placement fixture needs one adjacent eastern Cell")
        spatial = east[0]

    destination = cell_center(spatial["bounds"])
    request(args.source_endpoint, "/v2/command", mesh["client_token"],
            {"id": nonce + "-placement", "command": {"Target": player, "Kind": 1, "Vector": destination}},
            limit=4096, timeout=args.request_timeout)
    timer_id = nonce + "-placement-timer"
    seconds, nanos = divmod(args.fixture_timer_at_ns, 1_000_000_000)
    at = datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%S") + f".{nanos:09d}Z"
    command = {"Target": player, "Kind": 3, "Key": "fixture-recovered-timer",
               "Component": {"Public": True, "Data": base64.b64encode(timer_id.encode()).decode()}}
    request(args.source_endpoint, "/v2/timer", mesh["client_token"],
            {"id": timer_id, "at": at, "command": command}, limit=4096, timeout=args.request_timeout)
    return {"mode": mode, "position": destination, "spatial_cell": spatial["cell"],
            "timer_id": timer_id, "timer_at_unix_ns": args.fixture_timer_at_ns}


def run(args, mesh, token, assignment, *, before_fault=None, after_fault=None):
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    cell = assignment["cell"]
    summary = {"evidence_version": 1, "status": "started", "started_at": utcnow(),
               "world": mesh["world"], "space": mesh["space"],
               "mode": "loopback_smoke" if args.local_smoke else "operator_observed_endpoint_fault",
               "source": args.source, "successor": args.successor, "cell": cell,
               "endpoints": {"gateway": args.gateway, "source": args.source_endpoint, "successor": args.successor_endpoint},
               "allowed_client_recovery_ms": args.max_recovery_ms,
               "recovery_timeout_ns": args.recovery_timeout * 1_000_000_000, "timeline": {}}
    path = output / "recovery.json"
    save_json(path, summary)
    try:
        summary["gateway_scope"] = verify_gateway_scope(args.gateway, token, mesh, args.request_timeout)
        summary["source_before"] = preflight(args.source_endpoint, mesh, args.source, cell, args.source, args.request_timeout)
        summary["successor_before"] = preflight(args.successor_endpoint, mesh, args.successor, cell, args.source,
                                                 args.request_timeout)
        if (summary["successor_before"]["topology_version"] != summary["source_before"]["topology_version"]
                or summary["successor_before"]["incarnation"] == summary["source_before"]["incarnation"]):
            raise ValueError("source and standby did not establish distinct incarnations on the same topology")
        nonce = uuid4().hex
        center = cell_center(assignment["bounds"])
        join = json.loads(request(args.gateway, "/v1/join", token,
                                  {"name": "recovery-" + nonce[:12], "position": center},
                                  limit=4096, timeout=args.request_timeout))
        player, session_token = join["entity"], join["token"]
        if not positive_int(player) or not isinstance(session_token, str) or len(session_token) != 43:
            raise ValueError("gateway did not issue a valid test session")
        summary["player"] = player
        client = Client(args.gateway, session_token, player)
        walk, hold, fresh = [nonce + "-" + name for name in ("walk", "hold", "resumed")]
        delta = assignment["bounds"]["Max"]["X"] - center["X"]
        velocity = {"X": min(1, delta / (2 * args.request_timeout + 2)), "Y": 0}
        if velocity["X"] <= 0:
            raise ValueError("source Cell has no interior displacement for the test actor")
        client.input(walk, velocity, args.request_timeout)
        client.input(hold, ZERO, args.request_timeout)
        fixture = None
        if args.fixture_placement:
            fixture = fixture_held_actor(args, mesh, assignment, player, nonce)
            summary["fixture_placement"] = fixture
        ids = (walk, hold, fresh)
        before = inspect(args, mesh, player, ids)
        summary["before"] = before
        verify_initial(before, args.source, cell)

        def verify_armed():
            direct_source = preflight(args.source_endpoint, mesh, args.source, cell, args.source, args.request_timeout)
            direct_standby = preflight(args.successor_endpoint, mesh, args.successor, cell, args.source, args.request_timeout)
            if (direct_source != summary["source_before"] or direct_standby != summary["successor_before"]
                    or inspect(args, mesh, player, ids) != before):
                raise ValueError("the armed source, standby, actor or receipts changed before the fault permit")
            if before_fault is not None:
                before_fault()
            summary["armed_source_rechecked"] = True
            summary["armed_standby_rechecked"] = True
            return direct_source, direct_standby

        with (output / "client-probes.jsonl").open("w") as samples:
            status, _ = timed_probe(lambda: client.observe(before, args.request_timeout), "initial_view", samples)
            if status != "ok":
                raise ValueError("gateway did not establish the initial authorized player position")
            armed = {"nonce": nonce, "source": args.source,
                     "source_endpoint": args.source_endpoint, "player": player, "successor": args.successor,
                     "successor_endpoint": args.successor_endpoint}
            if fixture:
                armed["fixture_placement"] = fixture
            save_json(output / "armed.json", armed)
            print(output / "armed.json", flush=True)
            summary["timings"] = collect_cutover(
                args, output, nonce, client, before, fresh, samples, summary["timeline"], verify_armed,
                after_fault=after_fault,
            )
            summary["client_stream"] = {"ack": client.ack, "position_sequence": client.sequence}
        after = inspect(args, mesh, player, ids)
        summary.update(after=after, receipt_evidence=audit_counts(before, after))
        verify_cutover(before, after, args.successor)
        summary["successor_after"] = preflight(args.successor_endpoint, mesh, args.successor, cell, args.successor,
                                               args.request_timeout)
        if summary["successor_after"]["topology_version"] <= summary["source_before"]["topology_version"]:
            raise ValueError("successor did not publish a newer topology")
        if summary["successor_after"]["incarnation"] != summary["successor_before"]["incarnation"]:
            raise ValueError("configured standby incarnation changed before the successor check")
        client.input(walk, velocity, args.request_timeout)
        after_replay = inspect(args, mesh, player, ids)
        summary["after_replay"] = after_replay
        if after_replay != after:
            raise ValueError("replaying the original nonzero input altered the durable entity or receipts")
        summary["original_input_replay_unchanged"] = True
        if (args.max_recovery_ms is not None
                and summary["timings"]["client_recovery_upper_bound_ns"] > args.max_recovery_ms * 1_000_000):
            raise ValueError("the measured client recovery upper bound exceeded the configured gate")
        summary["status"] = "passed"
    except (KeyError, TypeError, ValueError, OSError) as err:
        # Request errors never carry response bodies. Keep the join credential
        # out of summaries even if a deployment accidentally reused it.
        summary.update(status="failed", error=redacted(err, mesh, token))
        raise
    finally:
        summary["finished_at"] = utcnow()
        save_json(path, summary)
    print(path, flush=True)


def redacted(error, mesh, token):
    data = scrub(str(error).encode(), mesh)
    if token:
        data = data.replace(token.encode(), b"[REDACTED]")
    return data.decode(errors="replace")


def configure(args, mesh):
    if args.test_world != mesh["world"] or not all(isinstance(mesh[key], str) and mesh[key] for key in ("world", "space", "secret")):
        raise ValueError("--test-world must match the isolated mesh configuration")
    if not positive_int(mesh.get("member_lease_ttl")):
        raise ValueError("source stop acceptance needs a mesh with membership leases")
    if type(mesh.get("sticky_motion_pages", False)) is not bool:
        raise ValueError("sticky_motion_pages must be a boolean in the mesh configuration")
    assigned = [item for item in mesh["assignments"] if item["node"] == args.source]
    standby = [item for item in mesh.get("standby", []) if item["node"] == args.successor]
    if len(assigned) != 1 or len(standby) != 1 or assigned[0]["cell"] != standby[0]["cell"]:
        raise ValueError("expected an active source and its configured successor for the same Cell")
    args.gateway, args.source_endpoint, args.successor_endpoint = map(base_url, (args.gateway, args.source_endpoint, args.successor_endpoint))
    args.store = list(map(base_url, args.store.split(",")))
    args.store_tls_args = store_tls_arguments(args, args.store)
    worker_urls = (args.source_endpoint, args.successor_endpoint)
    urls = [args.gateway, *worker_urls, *args.store]
    if len(set(urls)) != len(urls):
        raise ValueError("gateway, Worker and store endpoints must be distinct")
    resolved = {url: endpoint_ips(url, args.local_smoke) for url in urls}
    if not args.local_smoke:
        if not args.allow_plaintext and any(not url.startswith("https://") for url in urls):
            raise ValueError("remote acceptance requires HTTPS unless --allow-plaintext is explicit")
        if resolved[worker_urls[0]] & resolved[worker_urls[1]]:
            raise ValueError("remote source and successor must have distinct reachable addresses")
    return assigned[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--local-smoke", action="store_true")
    mode.add_argument("--execute-remote", action="store_true")
    parser.add_argument("--allow-plaintext", action="store_true")
    parser.add_argument("--mesh", type=Path, required=True)
    parser.add_argument("--test-world", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--worldctl", type=Path, required=True)
    parser.add_argument("--store", required=True, help="comma-separated store origins for read-only audit")
    add_store_tls_options(parser)
    parser.add_argument("--gateway", required=True)
    parser.add_argument("--join-token-file", type=Path, required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--source-endpoint", required=True)
    parser.add_argument("--successor", required=True)
    parser.add_argument("--successor-endpoint", required=True)
    parser.add_argument("--arm-timeout", type=int, default=120, help="seconds to wait for the operator request")
    parser.add_argument("--recovery-timeout", type=int, default=30, help="seconds from fault permit to completed probes")
    parser.add_argument("--request-timeout", type=float, default=1, help="maximum seconds for a client or health request")
    parser.add_argument("--probe-ms", type=int, default=100)
    parser.add_argument("--max-recovery-ms", type=int, help="optional gate for the client recovery upper bound")
    parser.add_argument("--fixture-placement", choices=("coupled", "sticky"), help=argparse.SUPPRESS)
    parser.add_argument("--fixture-timer-at-ns", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if ((args.fixture_placement is None) != (args.fixture_timer_at_ns is None)
            or (args.fixture_placement is not None and not args.local_smoke)):
        parser.error("held placement and timer options require the local recovery fixture")
    token, mesh = "", {}
    try:
        if (not 1 <= args.arm_timeout <= 600 or not 1 <= args.recovery_timeout <= 300
                or not math.isfinite(args.request_timeout) or not 0.1 <= args.request_timeout <= 5
                or not 20 <= args.probe_ms <= 1000
                or (args.max_recovery_ms is not None and args.max_recovery_ms <= 0)):
            raise ValueError("invalid probe or recovery deadline")
        mesh = json.loads(read_private(args.mesh, 1 << 20))
        if not isinstance(mesh, dict):
            raise ValueError("mesh config must be a JSON object")
        assignment = configure(args, mesh)
        args.worldctl = args.worldctl.resolve()
        if not args.worldctl.is_file() or not os.access(args.worldctl, os.X_OK):
            raise ValueError("provide the built worldctl executable")
        token = read_private(args.join_token_file, 4096).decode().strip()
        if not token or any(char.isspace() for char in token):
            raise ValueError("join token file must contain one nonempty credential")
        os.umask(0o077)
        run(args, mesh, token, assignment)
    except (KeyError, TypeError, ValueError, OSError) as err:
        parser.exit(1, "recovery acceptance: " + redacted(err, mesh, token) + "\n")


if __name__ == "__main__":
    main()
