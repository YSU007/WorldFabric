#!/usr/bin/env python3
"""Verify a captured three-domain host-loss round without contacting live endpoints."""

import argparse
from dataclasses import asdict
from datetime import datetime, timedelta
import errno
from hashlib import sha256
import json
from pathlib import Path
import re

from etcd_quorum_audit import SCOPE as QUORUM_SCOPE, UNREACHABLE, https_origin, verify_samples
from gateway_recovery_acceptance import audit_session_receipts
from host_loss_acceptance import exported_fault_plan, quorum_receipt_scope, surviving_write_paths
from verify_gateway_recovery import EVIDENCE_LIMITS, decode, positive, read_evidence, require, verify_run as verify_gateway


SCOPE = "operator_observed_domain_endpoint_outage"
UNREACHABLE_RESULTS = {"timed_out", *(errno.errorcode[code] for code in UNREACHABLE)}


def tcp_sample(sample, address, outcomes, label, *, endpoint=None):
    addresses = sample["addresses"]
    require(isinstance(sample.get("observed_at"), str) and bool(sample["observed_at"]) and
            list(addresses) == [address] and addresses[address] in outcomes and
            (endpoint is None or sample["endpoint"] == endpoint),
            f"{label} does not establish the original TCP endpoint observation")


def verify_capture_order(report, recovery, quorum):
    ordered = (report["started_at"], quorum["before"]["recorded_at"], recovery["started_at"],
               quorum["armed"]["recorded_at"], recovery["finished_at"], quorum["after"]["recorded_at"],
               quorum["final"]["recorded_at"], report["finished_at"])
    try:
        times = [datetime.fromisoformat(value) for value in ordered]
    except (TypeError, ValueError):
        raise ValueError("capture timestamps must be valid UTC timestamps") from None
    require(all(value.utcoffset() == timedelta(0) for value in times) and times == sorted(times),
            "quorum and Gateway captures do not follow the same recorded fault round")


def quorum_samples(raw, plan, declared, *, before=None):
    failed = plan.failed_voter if before is not None else None
    required_addresses = {endpoint: declared[endpoint] for endpoint in plan.voters if endpoint != failed}
    require(raw["scope"] == QUORUM_SCOPE and raw["physical_host_verification"] == "not_observed" and
            raw["failed"] == failed and raw["resolved"] == required_addresses,
            "quorum capture scope or original listener addresses disagree with the deployment")
    checks = raw["unreachable"]
    require(isinstance(checks, list) and len(checks) == (2 if failed else 0),
            "quorum capture is missing the failed voter's original address observations")
    for check in checks:
        tcp_sample(check, plan.failed_address, UNREACHABLE_RESULTS, "failed voter")
    quorum = verify_samples(raw["samples"], plan.voters, failed, before)
    require(raw["quorum"] == quorum, "quorum summary disagrees with the original raw observations")
    return quorum


def verify_quorums(captures, plan, declared, topology):
    before = quorum_samples(captures["before"], plan, declared)
    armed = quorum_samples(captures["armed"], plan, declared)
    peers = {https_origin(row["store"]): https_origin(row["peer"]) for row in topology["domains"].values()}
    require({origin: member["peer"] for origin, member in before["members"].items()} == peers and
            before["leader_id"] == before["live_members"][plan.failed_voter] and armed == before,
            "the target was not the same original Leader at the baseline and permit")
    after = quorum_samples(captures["after"], plan, declared, before=before)
    quorum_samples(captures["final"], plan, declared, before=before)
    return quorum_receipt_scope({"quorum": before}), quorum_receipt_scope({"quorum": after})


def verify_tcp_roles(report, plan, recovery, probes):
    boundary = report["target_roles_tcp_at_fault"]
    started, ended = boundary["started_monotonic_ns"], boundary["ended_monotonic_ns"]
    timeline = recovery["timeline"]
    source_probes = [probe for probe in probes if probe["phase"] == "source_health"]
    require(positive(started) and positive(ended) and source_probes and
            timeline["operator_applied_observed_ns"] <= started <= ended <= source_probes[0]["start_ns"],
            "complete target role outage must be observed before source health and recovery probes")
    roles = {"gateway": plan.failed_gateway, "voter": plan.failed_voter,
             **{f"worker:{node}": origin for node, origin in plan.failed_workers.items()}}
    require(set(boundary["samples"]) == set(roles), "outage boundary must cover the Gateway, voter and both Workers")
    for role, origin in roles.items():
        tcp_sample(boundary["samples"][role], plan.failed_address, UNREACHABLE_RESULTS, role, endpoint=origin)

    for phase, outcomes in (("armed", {"reachable"}), ("before_new_sessions", UNREACHABLE_RESULTS),
                            ("after_new_sessions", UNREACHABLE_RESULTS)):
        workers = report[f"target_workers_tcp_{phase}"]
        require(set(workers) == set(plan.failed_workers), f"{phase} TCP evidence does not cover both Workers")
        for node, origin in plan.failed_workers.items():
            tcp_sample(workers[node], plan.failed_address, outcomes, node, endpoint=origin)

    first, last = (report[f"failed_gateway_{phase}_new_sessions"] for phase in ("before", "after"))
    for phase, probe in (("before", first), ("after", last)):
        tcp_sample(report[f"failed_gateway_original_tcp_{phase}"], plan.failed_address,
                   UNREACHABLE_RESULTS, "failed Gateway")
        require(probe["endpoint"] == plan.failed_gateway and probe["phase"] == "gateway_health" and
                probe["outcome"] == "transport_unavailable" and positive(probe["start_ns"]) and
                positive(probe["end_ns"]) and probe["start_ns"] <= probe["end_ns"],
                "failed Gateway evidence must establish unavailability before and after new sessions")
    require(max(timeline["first_recovered_input_ns"], timeline["first_recovered_view_ns"])
            <= first["start_ns"] <= first["end_ns"] <= last["start_ns"],
            "failed Gateway checks must follow original session recovery and bracket the new session writes")
    return roles, first["end_ns"], last["start_ns"]


def session_identity(session, endpoint, cell):
    ids = session["input_ids"]
    require(session["endpoint"] == endpoint and session["cell"] == cell and positive(session["entity"]) and
            positive(session["joined_monotonic_ns"]) and positive(session["input_ack_monotonic_ns"]) and
            session["joined_monotonic_ns"] <= session["input_ack_monotonic_ns"] and len(ids) == 2 and
            re.fullmatch(r"[0-9a-f]{32}-walk", ids[0]) and ids[1] == ids[0].removesuffix("-walk") + "-hold",
            "invalid Gateway session identity, timing or input IDs")


def captured_receipts(scope, quorum, session, owner, receipts, cut=0):
    require(set(receipts) == set(quorum["member_ids"]), "receipt capture must include exactly the original serving voters")
    proofs = audit_session_receipts(scope, quorum, session, owner, lambda endpoint, _: receipts[endpoint], after_revision=cut)
    return next(iter(proofs.values()))["receipts"]


def verify_armed_paths(report, plan, probe_window, voters, seen, scope):
    evidence = report["armed_write_paths"]
    start, end = evidence["started_monotonic_ns"], evidence["ended_monotonic_ns"]
    initial_view_end, pre_permit_view_start = probe_window
    require(positive(start) and positive(end)
            and max(initial_view_end, report["lost_session"]["input_ack_monotonic_ns"]) <= start <= end <= pre_permit_view_start,
            "armed write paths fall outside the pre-permit window")
    sessions = evidence["sessions"]
    routes = list(surviving_write_paths(plan))
    require(isinstance(sessions, list) and len(sessions) == len(routes),
            "armed write paths must cover both surviving Gateways and every Cell")
    for session, (endpoint, cell, owner, _) in zip(sessions, routes, strict=True):
        session_identity(session, endpoint, cell)
        require(session["entity"] not in seen and start <= session["joined_monotonic_ns"]
                and session["input_ack_monotonic_ns"] <= end,
                "an armed write path reused an entity or fell outside the pre-permit window")
        seen.add(session["entity"])
        captured_receipts(scope, voters, session, owner, session["receipts"])
    return len(sessions)


def verify_sessions(report, plan, recovery, before, after, opened_ns, closed_ns, *, armed_window):
    scope = {key: report[key] for key in ("world", "space")}
    version = report.get("evidence_version", 1)
    require(type(version) is int and version in (1, 2), "unsupported host-loss evidence version")
    lost = report["lost_session"]
    session_identity(lost, plan.failed_gateway, plan.cell)
    require(lost["entity"] != recovery["player"] and lost["input_ack_monotonic_ns"] <= recovery["timeline"]["fault_permit_ns"],
            "the lost Gateway session must be distinct and acknowledged before the fault permit")
    retained = captured_receipts(scope, before, lost, plan.source, report["lost_receipts_before"])
    require(retained == captured_receipts(scope, after, lost, plan.source, report["lost_receipts_after"]),
            "an acknowledged input at the lost Gateway changed after the outage")
    seen = {lost["entity"], recovery["player"]}
    armed = verify_armed_paths(report, plan, armed_window, before, seen, scope) if version == 2 else 0

    affected, unaffected = report["new_sessions"], report["unaffected_cell_sessions"]
    require(set(affected) == set(plan.live_gateways) and set(unaffected) == set(plan.unaffected_cells) and
            {session["endpoint"] for session in unaffected.values()} == set(plan.live_gateways),
            "new session evidence must cover both surviving Gateways and every Cell")
    if version == 2:
        for endpoint, cell, _, _ in surviving_write_paths(plan):
            if cell != plan.cell:
                require(unaffected[cell]["endpoint"] == endpoint,
                        "post-fault session did not use the armed Gateway and Cell pair")
    sessions = [(session, endpoint, plan.cell, plan.successor) for endpoint, session in affected.items()]
    sessions.extend((session, session["endpoint"], cell, plan.unaffected_cells[cell]) for cell, session in unaffected.items())
    for session, endpoint, cell, owner in sessions:
        session_identity(session, endpoint, cell)
        require(session["entity"] not in seen and opened_ns <= session["joined_monotonic_ns"] and
                session["input_ack_monotonic_ns"] <= closed_ns,
                "a fresh session reused an entity or fell outside the verified outage window")
        seen.add(session["entity"])
        captured_receipts(scope, after, session, owner, session["receipts"], recovery["after"]["record_revision"])
    return len(retained), len(sessions), armed


def continuity_matches(recorded, replayed):
    if recorded == replayed:
        return True
    # Captures created before the session-busy probe field use the older
    # summary shape. Only the redundant zero counter can be absent.
    return (isinstance(recorded, dict) and "session_busy_probes" not in recorded
            and replayed.get("session_busy_probes") == 0
            and recorded | {"session_busy_probes": 0} == replayed)


def verify_run(root, topology, mesh):
    artifacts = {}

    def read(name, limit=1 << 20):
        artifacts[name] = read_evidence(root, name, limit=limit)
        return decode(artifacts[name])

    report = read("host-loss.json")
    require(report["status"] == "passed" and report["scope"] == SCOPE and report["physical_host_verification"] == "not_observed",
            "host-loss capture did not pass with the expected scope")
    plan, declared = exported_fault_plan(report["world"], mesh, topology, report["failed_domain"])
    expected = asdict(plan)
    for key in ("live_gateways", "voters"):
        expected[key] = list(expected[key])
    require(report["space"] == mesh["space"] and report["plan"] == expected, "fault plan disagrees with the exported deployment")

    captures = {phase: read(f"quorum-{phase}.json") for phase in ("before", "armed", "after", "final")}
    before, after = verify_quorums(captures, plan, declared, topology)
    gateway = verify_gateway(root / "gateway-fault", world=report["world"], space=report["space"])
    recovery = read("gateway-fault/recovery.json")
    verify_capture_order(report, recovery, captures)
    raw_probes = read_evidence(root, "gateway-fault/client-probes.jsonl", limit=EVIDENCE_LIMITS["client-probes.jsonl"])
    require(sha256(raw_probes).hexdigest() == gateway["sha256"]["client-probes.jsonl"] and
            sha256(artifacts["gateway-fault/recovery.json"]).hexdigest() == gateway["sha256"]["recovery.json"] and
            continuity_matches(report["continuity"], gateway) and gateway["mode"] == "operator_observed_endpoint_fault" and
            gateway["cell"] == plan.cell and gateway["source"]["node"] == plan.source and
            gateway["successor"]["node"] == plan.successor and recovery["endpoints"] ==
            {"gateway": plan.live_gateways[0], "source": plan.source_endpoint, "successor": plan.successor_endpoint},
            "original Gateway recovery capture does not bind the expected route and reviewed bytes")
    probes = [decode(line) for line in raw_probes.splitlines()]
    roles, opened, closed = verify_tcp_roles(report, plan, recovery, probes)
    kept, new, armed = verify_sessions(report, plan, recovery, before, after, opened, closed,
                                      armed_window=(probes[0]["end_ns"], probes[1]["start_ns"]))
    digests = {name: sha256(raw).hexdigest() for name, raw in artifacts.items()}
    digests.update({f"gateway-fault/{name}": digest for name, digest in gateway["sha256"].items()})
    result = {"status": "verified", "scope": SCOPE, "physical_host_verification": "not_observed",
              "world": report["world"], "space": report["space"], "failed_domain": report["failed_domain"],
              "offline_target_roles": sorted(roles), "surviving_voters": after["member_ids"],
              "verified_cells": sorted({plan.cell, *plan.unaffected_cells}), "post_fault_sessions": new,
              "unchanged_lost_gateway_receipts": kept, "timings": gateway["timings"], "sha256": digests}
    if armed:
        result["pre_fault_write_paths"] = armed
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--topology", type=Path, required=True)
    parser.add_argument("--mesh", type=Path, required=True)
    args = parser.parse_args()
    try:
        topology, mesh = (decode(read_evidence(path.parent, path.name, limit=1 << 20)) for path in (args.topology, args.mesh))
        result = verify_run(args.run_dir, topology, mesh)
    except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError, RecursionError) as error:
        parser.exit(1, f"Host loss evidence: {error}\n")
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
