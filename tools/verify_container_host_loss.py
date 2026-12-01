#!/usr/bin/env python3
"""Verify grouped Gateway loss on one Docker bridge from local evidence."""

import argparse
from hashlib import sha256
from ipaddress import ip_address, ip_network
import json
from pathlib import Path
import re

from container_host_loss import exact_receipt, roles_by_group, verify_majority
from gateway_recovery_acceptance import operation_id
from multihost_tls_fixture import HOST_GROUP_GATEWAYS
from reconcile_checkpoint_receipts import CLUSTER_ID, DIGEST, MAX_UINT64, validate_scope
from verify_gateway_recovery import decode, positive, read_evidence, require, verify_run as verify_gateway


SCOPE = "logical_host_groups_on_one_local_docker_bridge"
MANIFEST = "container-host-loss.json"
GROUPS = roles_by_group(True)
ROLE_NAMES = {"audit", *(role for members in GROUPS.values() for role in members)}
VOTER_ROLES = {members[0] for members in GROUPS.values()}


def origin(role, port=8443):
    return f"https://{role}.dwe.example:{port}"


def voter_id(value):
    return isinstance(value, str) and CLUSTER_ID.fullmatch(value) and int(value) <= MAX_UINT64


def fixture_directory(path):
    require(path.is_dir() and not path.is_symlink(), f"{path.name} must be a fixture directory")
    return path


def verify_containers(case, stopped):
    containers, network = case["containers_before"], case["network"]
    require(set(containers) == ROLE_NAMES and network["internal"] is True and DIGEST.fullmatch(network["id"]),
            "invalid initial roles or isolation network")
    subnet = ip_network(network["subnet"])
    for role, row in containers.items():
        require(row["alias"] == f"{role}.dwe.example" and DIGEST.fullmatch(row["container_id"]) and
                DIGEST.fullmatch(row["sandbox_id"]) and re.fullmatch(r"net:\[[0-9]+\]", row["network_namespace"]) and
                positive(row["pid"]) and ip_address(row["address"]) in subnet,
                f"invalid container identity or isolation for {role}")
    for field in ("address", "container_id", "sandbox_id", "network_namespace", "pid"):
        require(len({row[field] for row in containers.values()}) == len(containers),
                f"initial containers share {field}")
    killed = [{"role": role, "container_id": containers[role]["container_id"], "exit_code": 137} for role in stopped]
    require(case["fault"] == killed, "fault does not identify every original stopped container")
    survivors = {role: row["container_id"] for role, row in containers.items() if role not in stopped}
    require(case["surviving_containers"] == survivors, "a survivor is missing, extra or has a different container ID")
    require(case["gateway_recovery"]["fault"] == {**killed[1], "group": killed}, "Gateway fault disagrees with the group")
    return containers


def verify_voters(case, containers, failed_role):
    resolved = {origin(role, 2379): containers[role]["address"] for role in VOTER_ROLES}
    failed = origin(failed_role, 2379)
    initial, before, armed, after = (case["quorum_" + phase] for phase in ("initial", "before", "armed", "after"))
    for quorum in (initial, before, armed, after):
        expected = {endpoint: ip for endpoint, ip in resolved.items() if quorum is not after or endpoint != failed}
        members = quorum["member_ids"]
        require(quorum["resolved"] == expected and set(members) == set(expected) and
                sorted(quorum["endpoints"]) == sorted(quorum["linearizable_health"]) == sorted(expected) and
                voter_id(quorum["cluster_id"]) and all(voter_id(member) for member in members.values()) and
                len(set(members.values())) == len(members) and members[quorum["leader_endpoint"]] == quorum["leader_id"],
                "quorum endpoint resolution, member identity, or leader disagrees with the fixture")
    require(initial["cluster_id"] == before["cluster_id"] == armed["cluster_id"] and
            initial["member_ids"] == before["member_ids"] == armed["member_ids"] and
            before["leader_endpoint"] == armed["leader_endpoint"] == failed,
            "the planned failed voter was not leader of the original armed quorum")
    verify_majority(before, after, failed)
    return before, after


def verify_writes(rows, quorum, world, cut):
    members = quorum["member_ids"]
    require(set(rows) == set(members), "expected independent writes from both original survivors")
    revisions = {}
    for index, writer in enumerate(sorted(members), 1):
        row = rows[writer]
        key, value = f"/dwe-host-loss/{world}/{index}", row["value"]
        revision, header = row["confirmed_revision"], row["put_response"]["header"]
        require(row["key"] == key and re.fullmatch(r"[0-9a-f]{32}", value) and positive(revision) and cut < revision and
                header["revision"] == revision and str(header["cluster_id"]) == quorum["cluster_id"] and
                str(header["member_id"]) == members[writer] and set(row["linearizable_reads"]) == set(members),
                "surviving voter write or its cross-read does not bind the original cluster and revision")
        for reader, member in members.items():
            read = row["linearizable_reads"][reader]
            expected = exact_receipt(read["response"], key, value, revision, quorum["cluster_id"], member)
            require(read == {**expected, "response": read["response"]}, "durable write receipt summary disagrees with its read")
        revisions[writer] = revision
        cut = revision
    return revisions


def verify_session(session, scope, role, cell):
    ids = session["input_ids"]
    require(session["endpoint"] == origin(role) and session["scope"] == scope and session["cell"] == cell and
            positive(session["entity"]) and positive(session["joined_monotonic_ns"]) and
            positive(session["input_ack_monotonic_ns"]) and
            session["joined_monotonic_ns"] <= session["input_ack_monotonic_ns"] and len(ids) == 2 and
            re.fullmatch(r"[0-9a-f]{32}-walk", ids[0]) and ids[1] == ids[0].removesuffix("-walk") + "-hold",
            f"invalid scoped walk and hold session at {role}")


def verify_receipts(rows, quorum, scope, session, owner, identities, *, cut=0):
    members = quorum["member_ids"]
    require(set(rows) == set(members), "Gateway inspection omitted an original voter or contains an extra endpoint")
    entity = session["entity"]
    keys = tuple((entity, operation_id(entity, input_id)) for input_id in session["input_ids"])
    expected = None
    for endpoint, proof in rows.items():
        identities.append("member_id" in proof)
        if identities[-1]:
            require(proof["member_id"] == members[endpoint], "Gateway receipt read used a different original voter")
        # Checkpoint inspection uses the same receipt schema. The member ID is
        # checked independently against the recorded endpoint and quorum.
        entries = validate_scope({key: value for key, value in proof.items() if key != "member_id"},
                                 "Gateway receipt inspection", cut)
        require({key: proof[key] for key in scope} == scope and proof["cluster_id"] == quorum["cluster_id"] and
                tuple(entries) == keys, "Gateway receipt scope, cluster or ordered selection disagrees with the session")
        walk, hold = entries.values()
        require(all(row["found"] is True and row["outcome"] == "applied" and row["owner"] == owner
                    for row in (walk, hold)) and walk["epoch"] == hold["epoch"] and
                walk["revision"] < hold["revision"] and walk["version"] < hold["version"],
                "Gateway receipt order or authority disagrees with the acknowledged inputs")
        require(expected is None or entries == expected, "original voters disagree on Gateway receipts")
        expected = entries
    return list(expected.values())


def verify_ingress(case, scope, recovery, before, after, lost, continuing, primary, successor, cut, identities):
    ingress = case["ingress"]
    survivors = sorted(set(HOST_GROUP_GATEWAYS.values()) - {lost})
    timeline = recovery["timeline"]
    permit = timeline["fault_permit_ns"]
    require(ingress["lost_gateway_role"] == lost and ingress["continuing_gateway_role"] == continuing and
            sorted(ingress["surviving_gateway_roles"]) == survivors and
            ingress["fault_permit_monotonic_ns"] == permit and ingress["continuing_session_entity"] == recovery["player"],
            "Gateway roles, continuing entity or permit disagree with the raw recovery evidence")
    lost_session, offline = ingress["lost_session_before"], ingress["lost_gateway_after"]
    verify_session(lost_session, scope, lost, primary)
    recovered = max(timeline[k] for k in ("first_recovered_input_ns", "first_recovered_view_ns"))
    require(lost_session["input_ack_monotonic_ns"] <= permit and
            offline["endpoint"] == origin(lost) and offline["phase"] == "gateway_health" and
            offline["outcome"] == "transport_unavailable" and recovered <= offline["start_ns"] <= offline["end_ns"],
            "lost Gateway acknowledgement and unavailability do not bracket the fault")
    original = verify_receipts(ingress["lost_receipts_before"], before, scope, lost_session, primary, identities)
    retained = verify_receipts(ingress["lost_receipts_after"], after, scope, lost_session, primary, identities, cut=cut)
    require(max(p["snapshot_revision"] for p in ingress["lost_receipts_before"].values()) <=
            recovery["before"]["record_revision"] and original == retained,
            "lost Gateway receipts precede a different cut or changed across the fault")

    sessions = ingress["new_sessions"]
    seen = {lost_session["entity"], recovery["player"]}
    require(len(seen) == 2 and set(sessions) == set(survivors), "expected distinct lost, continuing and surviving sessions")
    earliest = offline["end_ns"]
    verified = {}
    for role in survivors:
        session = sessions[role]
        verify_session(session, scope, role, primary)
        require(session["entity"] not in seen and earliest <= session["joined_monotonic_ns"],
                "surviving Gateway did not acknowledge a distinct new session after the fault")
        receipts = verify_receipts(session["receipts"], after, scope, session, successor, identities, cut=cut)
        revisions = [receipt["revision"] for receipt in receipts]
        require(cut < revisions[0], "new Gateway receipt did not advance the durable revision")
        cut = max(p["snapshot_revision"] for p in session["receipts"].values())
        earliest = session["input_ack_monotonic_ns"]
        seen.add(session["entity"])
        verified[role] = {"entity": session["entity"], "receipt_revisions": revisions,
                          "ack_from_permit_ns": earliest - permit}
    return verified


def verify_case(root, group, case, identities):
    require(case["status"] == "passed" and case["cleaned"] is True and case["fault_group"] == group,
            "case did not complete the required group fault and cleanup")
    stopped = GROUPS[group]
    failed, primary, _, lost = stopped
    successor = f"spare-{primary}"
    continuing = min(set(HOST_GROUP_GATEWAYS.values()) - {lost})
    scope = {key: case[key] for key in ("world", "space")}
    containers = verify_containers(case, stopped)
    before, after = verify_voters(case, containers, failed)

    folder = fixture_directory(fixture_directory(root / group) / "gateway-fault")
    gateway = verify_gateway(folder, **scope)
    raw = read_evidence(folder, "recovery.json")
    require(sha256(raw).hexdigest() == gateway["sha256"]["recovery.json"], "Gateway recovery evidence changed during verification")
    recovery = decode(raw)
    require(gateway["mode"] == "operator_observed_endpoint_fault" and gateway["cell"] == primary and
            recovery["endpoints"] == {"gateway": origin(continuing), "source": origin(primary), "successor": origin(successor)} and
            recovery["source"] == primary and recovery["successor"] == successor and
            case["gateway_recovery"]["timings"] == gateway["timings"] and
            case["gateway_recovery"]["receipt_evidence"] == gateway["receipt_evidence"],
            "Gateway recovery did not use the surviving ingress and standby of the stopped group")
    for role, proof in ((primary, gateway["source"]), (successor, gateway["successor"])):
        require(case["workers_before"][role] == {"cell": primary, "incarnation": proof["incarnation"]},
                "source or successor is not an original Worker incarnation")
    revisions = verify_writes(case["writes_after"], after, scope["world"], recovery["after"]["record_revision"])
    sessions = verify_ingress(case, scope, recovery, before, after, lost, continuing, primary, successor,
                              max(revisions.values()), identities)
    return {"cluster_id": before["cluster_id"], "world": scope["world"], "stopped_roles": list(stopped),
            "surviving_member_ids": after["member_ids"], "direct_write_revisions": revisions,
            "continuing_recovery": gateway, "retained_lost_ingress_receipts": 2, "new_sessions": sessions}


def verify_run(root, *, require_receipt_member_id=False):
    raw = read_evidence(fixture_directory(root), MANIFEST, limit=1 << 20)
    report = decode(raw)
    require(report["status"] == "passed" and report["scope"] == SCOPE and
            report["fault_kind"] == "whole_group_sigkill" and report["gateway_mode"] == "one_ingress_per_group" and
            report["group_roles"] == {group: list(roles) for group, roles in GROUPS.items()} and
            set(report["cases"]) == set(GROUPS), "expected all three grouped Gateway SIGKILL cases")
    cases, identities = {}, []
    networks = set()
    for group in GROUPS:
        case = report["cases"][group]
        try:
            cases[group] = verify_case(root, group, case, identities)
        except (KeyError, IndexError, OSError, TypeError, ValueError) as err:
            raise ValueError(f"group {group}: {err}") from err
        networks.add(case["network"]["id"])
    require(len({case["cluster_id"] for case in cases.values()}) == len(GROUPS) and
            len({case["world"] for case in cases.values()}) == len(networks) == len(GROUPS),
            "fault cases did not use separate clusters, Worlds and networks")
    require(not require_receipt_member_id or all(identities), "Gateway receipts lack same-read member_id evidence")
    return {"status": "verified", "scope": SCOPE, "physical_host_verification": "not_observed",
            "gateway_receipt_member_identity": "same_read" if all(identities) else "endpoint_bound",
            "manifest_sha256": sha256(raw).hexdigest(), "cases": cases}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--require-receipt-member-id", action="store_true",
                        help="require each Gateway receipt response to identify its original voter in the same read")
    args = parser.parse_args(argv)
    try:
        result = verify_run(args.run_dir, require_receipt_member_id=args.require_receipt_member_id)
    except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError, RecursionError) as err:
        parser.exit(1, f"Container host loss evidence: {err}\n")
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
