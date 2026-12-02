#!/usr/bin/env python3
"""Verify private container-group fault captures and publish a redacted audit."""

from argparse import ArgumentParser
from hashlib import sha256
import json
import re
import subprocess
from pathlib import Path
from urllib.parse import urlsplit

from verify_gateway_recovery import EVIDENCE_LIMITS, decode, read_evidence, require
from verify_host_loss_matrix import PERMIT_FILE, load_rounds, utc


SCOPE = "application_container_group_outage_on_three_hosts"
ACTIONS_SCOPE = "application_fixture_endpoint_outage"


def load(root, name, *, limit=1 << 20):
    return decode(read_evidence(root, name, limit=limit))


def audit_timings(recovery, probes, expected):
    permit = recovery["timeline"]["fault_permit_ns"]
    first_source_loss = next(i for i, row in enumerate(probes)
                             if row["phase"] == "source_health" and row["outcome"] == "transport_unavailable")
    healthy = max(row["end_ns"] for row in probes[:first_source_loss]
                  if row["phase"] in ("initial_view", "view_before_permit", "view") and row["outcome"] == "ok")
    recovered = {phase: min(row["end_ns"] for row in probes[first_source_loss+1:]
                            if row["phase"] == phase and row["outcome"] == "ok")
                 for phase in ("view", "fresh_input")}
    view_ns, input_ns = recovered["view"] - permit, recovered["fresh_input"] - permit
    result = {"fresh_view_from_permit_ns": view_ns, "fresh_input_from_permit_ns": input_ns,
              "client_recovery_upper_bound_ns": max(recovered.values()) - permit,
              "observed_view_gap_ns": recovered["view"] - healthy}
    require(min(view_ns, input_ns) > 0 and result == expected, "raw probe timing differs from verified timing")
    return result


def receipt_rows(captures, member_ids, cluster_id, entity, ids):
    require(set(captures) == set(member_ids), "receipt capture does not cover the expected voters")
    expected_ids = ["command:mmo:" + sha256(f"input:{entity}:{value}".encode()).hexdigest() for value in ids]
    examples = []
    for endpoint, proof in captures.items():
        rows = proof["receipts"]
        require(proof["member_id"] == member_ids[endpoint] and proof["cluster_id"] == cluster_id and
                [row["id"] for row in rows] == expected_ids and
                all(row["entity"] == entity and row["found"] is True and row["outcome"] == "applied" for row in rows),
                "receipt IDs, entity or original voter identity differ")
        examples.append(rows)
    require(bool(examples) and all(rows == examples[0] for rows in examples), "original voters disagree on stored receipts")
    return examples[0], len(captures) * len(ids)


def audit_receipts(report, recovery, before, after, verified):
    """Count all staged confirmations independently of the verifier summaries."""
    old = report["lost_session"]
    ids, entity = old["input_ids"], old["entity"]
    original, read_before = receipt_rows(report["lost_receipts_before"], before["live_members"], before["cluster_id"], entity, ids)
    retained, read_after = receipt_rows(report["lost_receipts_after"], after["live_members"], after["cluster_id"], entity, ids)
    require(original == retained and len(retained) == verified["unchanged_lost_gateway_receipts"],
            "lost Gateway receipts changed between quorum reads")

    original_actor = recovery["before"]["receipts"]
    resumed = recovery["after"]["receipts"]
    require(len(original_actor) == len(resumed) == 3 and original_actor[:2] == resumed[:2] and
            original_actor[2]["found"] is False and original_actor[2]["id"] == resumed[2]["id"] and
            resumed[2]["outcome"] == "applied" and resumed[2]["revision"] > recovery["before"]["record_revision"] and
            recovery["after"] == recovery["after_replay"], "original session recovery or deduplication differs")

    armed = report["armed_write_paths"]["sessions"]
    joined = list(report["new_sessions"].values()) + list(report["unaffected_cell_sessions"].values())
    require(len(armed) == verified["pre_fault_write_paths"] and len(joined) == verified["post_fault_sessions"],
            "validated Gateway and Cell paths disagree with original sessions")
    before_checks, after_checks = (
        sum(receipt_rows(session["receipts"], quorum["live_members"], quorum["cluster_id"],
                         session["entity"], session["input_ids"])[1] for session in sessions)
        for sessions, quorum in ((armed, before), (joined, after)))
    return {"old_inputs_original_session_retained": len(original_actor[:2]), "new_input_original_session_committed": 1,
            "original_session_replay_unchanged": True, "lost_gateway_inputs_retained": len(retained),
            "lost_gateway_reads_before": read_before, "lost_gateway_reads_after": read_after,
            "pre_outage_paths": len(armed), "pre_outage_receipt_reads": before_checks,
            "post_outage_sessions": len(joined), "post_outage_receipt_reads": after_checks}


def container_action(root, domain, world, topology, permit):
    """Bind the original permit to the operator's supplemental fixture record."""
    role_layout = topology["domains"][domain]
    roles = [role_layout["gateway"], *role_layout["workers"].values()]
    origins = [role_layout["store"], role_layout["peer"], *(origin for role in roles for origin in role.values())]
    ports = {urlsplit(origin).port or 443 for origin in origins}
    require(bool(ports), "missing required original application listeners")
    if domain in ("a", "b"):
        local, terminal = ("local-fault-actions.json", "local-observer-terminal.json")
        action, observed = load(root, local), load(root, terminal)
        exits = {"docker": 0} | ({"publication": 0} if domain == "b" else {})
        require(action["scope"] == observed["scope"] == ACTIONS_SCOPE and action["target"] == observed["target"] == domain and
                action["world"] == observed["world"] == world and action["permit_utc"] == permit["permit_recorded_at"] and
                action["exits"] == exits and observed["collector_exit"] == 0 and observed["status"] == "passed",
                "operator fault action and observer capture do not bind the original permit")
        direct = observed["direct_target"]
        require(direct["address"] == role_layout["ipv4"] and all(value is True for value in direct["closed"].values()) and
                ports == {int(port) for port in direct["closed"]} and
                utc(permit["permit_recorded_at"]) <= utc(direct["observed_at"]) <= utc(observed["finished_at"]),
                "observer did not directly see the original application listeners close")
        return {"supplemental_closed_ports": len(direct["closed"]), "publication_stopped": "publication" in exits}, [local, terminal]

    local = "fault-action.json"
    action = load(root, local)
    require(action["scope"] == "application_container_and_test_publication" and action["host_ssh_reachable"] is True and
            action["permitted_at"] == permit["permit_recorded_at"] and ports == set(action["ports"]) and
            utc(action["permitted_at"]) <= utc(action["started_at"]) <= utc(action["fixture_unreachable_at"]),
            "operator C fault action does not bind the original permit and listener set")
    block_log, release_log = "fault-publication.log", "recovery-publication.log"
    blocked, released = (load(root, name) for name in (block_log, release_log))
    require(blocked["site"] == released["site"] == domain and blocked["action"] == "block" and
            released["action"] == "release" and all(isinstance(blocked[key], str) and blocked[key] and
                blocked[key] == released[key] for key in ("host", "rule")) and utc(blocked["at"]) < utc(released["at"]),
            "temporary C listener block lacks the matching removal")
    docker_log = "fault-docker.log"
    stopped = read_evidence(root, docker_log, limit=64 << 10).splitlines()
    require(sum(line.rstrip().endswith(b" Killed") for line in stopped) == 4,
            "C fault action does not show all application containers killed")
    return {"supplemental_closed_ports": len(action["ports"]), "test_port_inbound_block_removed": True,
            "management_ssh_remained_reachable": True}, [local, block_log, release_log, docker_log]


def archive_round(root, evidence, topology, verified):
    domain = verified["failed_domain"]
    plan = load(root, "plan.json")
    compose = load(root, "compose-manifest.json")
    topology_digest = sha256(read_evidence(root, "topology.json", limit=1 << 20)).hexdigest()
    require(plan["source_topology_sha256"] == compose["topology_sha256"] == topology_digest and
            compose["world"] == verified["world"] and compose["space"] == verified["space"] and
            set(compose["domains"]) == set(topology["domains"]), "fixture metadata does not bind the verified topology")
    expected_observer = "a" if domain == "c" else "c"
    require(plan["observer"] == expected_observer and plan["failed"] == domain and plan["world"] == verified["world"],
            "collector placement differs from the trial plan")
    if domain == "c":
        require(plan["aliases"]["b"]["kind"] == "existing_mac_to_b_bridge",
                "C round observer route does not record the A-to-B local bridge")
    paths = verified["sha256"]
    raw = {name: read_evidence(evidence, name, limit=EVIDENCE_LIMITS.get(name.removeprefix("gateway-fault/"), 1 << 20)) for name in paths}
    require({name: sha256(data).hexdigest() for name, data in raw.items()} == paths,
            "original bytes changed after endpoint verifier")
    report = decode(raw["host-loss.json"])
    recovery = decode(raw["gateway-fault/recovery.json"])
    probes = [decode(line) for line in raw["gateway-fault/client-probes.jsonl"].splitlines()]
    timings = audit_timings(recovery, probes, verified["timings"])
    before, after, final = (decode(raw[f"quorum-{phase}.json"])["quorum"] for phase in ("before", "after", "final"))
    require(len(before["live_members"]) == 3 and len(after["live_members"]) == len(final["live_members"]) == 2 and
            len({before["cluster_id"], after["cluster_id"], final["cluster_id"]}) == 1 and
            before["members"] == after["members"] == final["members"] and
            after["live_members"] == final["live_members"] and
            set(after["live_members"].items()) <= set(before["live_members"].items()), "quorum IDs changed across the outage")
    receipt_counts = audit_receipts(report, recovery, before, after, verified)
    action, supplements = container_action(root, domain, verified["world"], topology, decode(raw[PERMIT_FILE]))
    names = ["topology.json", "plan.json", "compose-manifest.json", *supplements]
    return {"observer_host": expected_observer, "original_voters_before": 3, "original_voters_during": 2,
            "observer_a_to_b_route": "mac_local_tls_adapter" if domain == "c" else None,
            "original_voter_set_preserved": True, "verified_cell_count": len(verified["verified_cells"]),
            "unreachable_gateway_count": 1, "unreachable_voter_count": 1, "unreachable_worker_count": 2,
            "timings": timings, "recovery_timeout_ns": recovery["recovery_timeout_ns"],
            "allowed_client_recovery_ms": recovery["allowed_client_recovery_ms"],
            "receipt_counts": receipt_counts, "action": action,
            "raw_artifact_sha256": paths, "fixture_artifact_sha256": {
                name: sha256(read_evidence(root, name, limit=1 << 20)).hexdigest() for name in names} |
            {"audit/mesh.json": sha256(read_evidence(root / "audit", "mesh.json", limit=1 << 20)).hexdigest()}}


def archive_failed(evidence):
    report = load(evidence, "host-loss.json")
    recovery = load(evidence, "gateway-fault/recovery.json")
    require(report["failed_domain"] == "c" and report["status"] == recovery["status"] == "failed" and
            report["error"] == recovery["error"] == "timed out waiting for direct Worker unavailability and original session recovery",
            "failed attempt does not match the original timeout capture")
    timeline = recovery["timeline"]
    require(not ("first_recovered_view_ns" in timeline and "first_recovered_input_ns" in timeline),
            "failed attempt unexpectedly contains both recovery witnesses")
    names = ("host-loss.json", "gateway-fault/recovery.json", "gateway-fault/client-probes.jsonl", PERMIT_FILE)
    return {"status": "failed", "target_host": "c", "reason": "original_session_recovery_timeout",
            "source_transport_loss_observed": "source_unavailable_ns" in timeline,
            "raw_artifact_sha256": {name: sha256(read_evidence(evidence, name,
                limit=EVIDENCE_LIMITS.get(name.removeprefix("gateway-fault/"), 1 << 20))).hexdigest() for name in names}}


def archive_preflight(root):
    name = "preflight-mode-rejected/collect.log"
    raw = read_evidence(root, name, limit=64 << 10)
    refusal = raw.splitlines()[-1]
    require(refusal.startswith(b"host loss acceptance: ") and refusal.endswith(b" must be a private regular file"),
            "C setup did not record the private file permission rejection")
    return {"status": "rejected_before_permit", "target_host": "c", "reason": "fixture_private_file_permissions",
            "sha256": {name: sha256(raw).hexdigest()}}


def archive_rotation(roots, failed):
    entries = []
    attempts = {}
    for root in roots:
        topology = load(root, "topology.json")
        domain = load(root, "plan.json")["failed"]
        require(domain in ("a", "b", "c") and domain not in attempts, "invalid or duplicate target")
        evidence = root / "evidence" / f"round-{domain}"
        attempts[domain] = (root, evidence, topology)
        entries.append((evidence, root / "topology.json", root / "audit" / "mesh.json"))
    _, verified, _ = load_rounds(entries)
    failures = [archive_failed(evidence) for evidence in failed]
    require(len({item["raw_artifact_sha256"]["host-loss.json"] for item in failures}) == len(failures),
            "repeated failed capture")
    return {"schema": 1, "scope": SCOPE, "declared_physical_hosts": 3,
            "physical_power_or_link_isolation_verified": False,
            "verified_scope": "original_application_endpoint_outage", "rounds": {
                domain: archive_round(*attempts[domain], verified[domain]) for domain in sorted(attempts)},
            "failed_prior_c_attempts": failures, "setup_rejections": [archive_preflight(attempts["c"][0])]}


def archive_build(root):
    """Read the privately staged files without rebuilding or starting them."""
    programs = {"linux_amd64": ("amd64", ("gatewayd", "worldctl", "worldd")),
                "linux_arm64": ("arm64", ("gatewayd", "worldctl", "worldd")),
                "darwin_arm64": ("darwin", ("bot", "worldctl"))}
    builds = {}
    revisions = set()
    for platform, (folder, applications) in programs.items():
        files = {}
        os, arch = platform.split("_")
        for program in applications:
            path = root / "binaries" / folder / program
            raw = read_evidence(path.parent, path.name, limit=64 << 20)
            version = subprocess.run(["go", "version", "-m", str(path)], check=True,
                capture_output=True, text=True, timeout=10).stdout.splitlines()
            settings = dict(line.removeprefix("\tbuild\t").split("=", 1) for line in version[1:]
                            if line.startswith("\tbuild\t"))
            go_version = version[0].split()[-1]
            revision, modified = (settings[key] for key in ("vcs.revision", "vcs.modified"))
            require(settings["GOOS"] == os and settings["GOARCH"] == arch and
                    re.fullmatch(r"[0-9a-f]{40}", revision) is not None and modified in ("true", "false") and
                    re.fullmatch(r"go[0-9]+\.[0-9]+\.[0-9]+", go_version) is not None,
                    "staged binary has invalid build provenance")
            revisions.add(revision)
            files[program] = {"sha256": sha256(raw).hexdigest(), "go_version": go_version,
                              "vcs_modified": modified == "true"}
        builds[platform] = files
    require(len(revisions) == 1, "staging binaries disagree on recorded VCS revision")
    return {"source_revision_from_build_stamps": revisions.pop(), "platforms": builds}


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--round", action="append", type=Path, required=True, metavar="PRIVATE_ATTEMPT_ROOT")
    parser.add_argument("--failed-c", action="append", default=[], type=Path, metavar="PRIVATE_EVIDENCE_ROUND")
    parser.add_argument("--build-root", type=Path, required=True, metavar="PRIVATE_LAB_ROOT")
    args = parser.parse_args()
    try:
        output = archive_rotation(args.round, args.failed_c)
        output["staged_go_binaries"] = archive_build(args.build_root)
    except (OSError, ValueError, KeyError, TypeError, IndexError, StopIteration, subprocess.SubprocessError) as error:
        # Upstream verifier diagnostics can contain endpoint URLs.
        parser.exit(1, f"Container group evidence could not be verified ({type(error).__name__})\n")
    print(json.dumps(output, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
