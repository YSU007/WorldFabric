#!/usr/bin/env python3
"""Audit an operator-controlled outage of one domain in a three-domain test world."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from ipaddress import IPv4Address
import json
import math
import os
from pathlib import Path
import socket
import ssl
import subprocess
import time
from types import SimpleNamespace
from urllib.parse import urlsplit
from urllib.request import HTTPSHandler, ProxyHandler, build_opener

from etcd_quorum_audit import audit as audit_quorum, https_origin, observe_unreachable, resolve_stores
from gateway_recovery_acceptance import audit_session_receipts, configure, read_private, redacted, run as gateway_run
from multihost_tls_probe import gateway_input_at, gateway_offline_at
import remote_acceptance
from remote_acceptance import NoRedirect, proxyless_env, save_json, store_tls_arguments, utcnow
from verify_gateway_recovery import verify_run


@dataclass(frozen=True)
class FaultPlan:
    cell: str
    source: str
    source_endpoint: str
    successor: str
    successor_endpoint: str
    failed_voter: str
    failed_gateway: str
    failed_workers: dict[str, str]
    failed_address: str
    unaffected_cells: dict[str, str]
    live_gateways: tuple[str, ...]
    gateway_addresses: dict[str, list[str]]
    voters: tuple[str, ...]


def exported_fault_plan(test_world, mesh, topology, target):
    if (not isinstance(test_world, str) or not test_world or mesh["world"] != test_world
            or topology["world"] != test_world or not mesh["space"] or topology["space"] != mesh["space"]):
        raise ValueError("test World and Space must match the private Mesh and exported topology")
    domains = topology["domains"]
    if set(domains) != {"a", "b", "c"} or target not in domains:
        raise ValueError("use the topology exported by the three-domain deployment generator")
    declared, workers, voters, gateways = {}, {}, {}, {}
    for name, row in domains.items():
        ip = str(IPv4Address(row["ipv4"]))
        voters[name] = https_origin(row["store"])
        gateways[name] = https_origin(row["gateway"]["api"])
        if len(row["workers"]) != 2:
            raise ValueError("each domain must contain two distinct Worker roles")
        origins = [voters[name], gateways[name]]
        for node, endpoint in row["workers"].items():
            if node in workers:
                raise ValueError("a Worker NodeID was listed in more than one domain")
            api = https_origin(endpoint["api"])
            workers[node] = (name, api)
            origins.append(api)
        if len(set(origins)) != len(origins) or set(origins) & declared.keys():
            raise ValueError("roles must have distinct API origins")
        if len({urlsplit(api).port or 443 for api in origins}) != len(origins):
            raise ValueError("roles on the same domain address must use distinct API ports")
        declared.update(dict.fromkeys(origins, [ip]))
    if len({declared[url][0] for url in voters.values()}) != 3:
        raise ValueError("each domain must declare a distinct IPv4 address")
    assigned = {row["cell"]: row["node"] for row in mesh["assignments"]}
    fallback = {row["cell"]: row["node"] for row in mesh["standby"]}
    if (len(assigned) != 3 or len(mesh["assignments"]) != 3 or len(mesh["standby"]) != 3
            or assigned.keys() != fallback.keys() or set(workers) != set(assigned.values()) | set(fallback.values())
            or len({workers[node][0] for node in assigned.values()}) != 3
            or any(workers[node][0] == workers[fallback[cell]][0] for cell, node in assigned.items())):
        raise ValueError("three Cells need separate primaries and a standby outside each primary domain")
    cell, = [cell for cell, node in assigned.items() if workers[node][0] == target]
    source, successor = assigned[cell], fallback[cell]
    failed_workers = {node: api for node, (domain, api) in workers.items() if domain == target}
    unaffected_cells = {key: assigned[key] for key in sorted(assigned) if key != cell}
    plan = FaultPlan(cell, source, workers[source][1], successor, workers[successor][1], voters[target],
                     gateways[target], failed_workers, declared[voters[target]][0], unaffected_cells,
                     tuple(url for domain, url in gateways.items() if domain != target),
                     {url: declared[url] for url in gateways.values()}, tuple(voters.values()))
    return plan, declared


def fault_plan(test_world, mesh, topology, target):
    plan, declared = exported_fault_plan(test_world, mesh, topology, target)
    if resolve_stores(declared) != declared:
        raise ValueError("a role DNS origin does not resolve to its declared domain address")
    return plan


def quorum_receipt_scope(evidence):
    quorum = evidence["quorum"]
    return {"cluster_id": quorum["cluster_id"], "member_ids": quorum["live_members"]}


def read_receipts(args, mesh, tls_args, endpoint, selections):
    command = [str(args.worldctl), "inspect-receipts", "-world", mesh["world"], "-space", mesh["space"],
               "-store", endpoint, "-timeout", "5s", *tls_args, *selections]
    completed = subprocess.run(command, env=proxyless_env(), stdin=subprocess.DEVNULL, capture_output=True, timeout=7)
    if completed.returncode or len(completed.stdout) > 64 << 10:
        raise ValueError(f"exact receipt query failed on {endpoint}")
    return json.loads(completed.stdout)


def observe_target_role(label, endpoint, address, *, reachable):
    try:
        if reachable:
            port = urlsplit(endpoint).port or 443
            with socket.create_connection((address, port), timeout=1):
                sample = {"observed_at": utcnow(), "addresses": {address: "reachable"}}
        else:
            sample = observe_unreachable(endpoint, [address])
    except (OSError, ValueError) as error:
        state = "reachable before the fault" if reachable else "unreachable during the outage"
        raise ValueError(f"{label}: expected the target endpoint to be {state} at its original address: {error}") from error
    return {"endpoint": endpoint, **sample}


def observe_target_workers(plan, *, reachable):
    return {node: observe_target_role(node, endpoint, plan.failed_address, reachable=reachable)
            for node, endpoint in plan.failed_workers.items()}


def observe_fault_boundary(plan):
    roles = {"gateway": plan.failed_gateway, "voter": plan.failed_voter,
             **{f"worker:{node}": endpoint for node, endpoint in plan.failed_workers.items()}}
    started = time.monotonic_ns()
    with ThreadPoolExecutor(max_workers=len(roles)) as executor:
        futures = {role: executor.submit(observe_target_role, role, endpoint, plan.failed_address, reachable=False)
                   for role, endpoint in roles.items()}
        samples = {role: future.result() for role, future in futures.items()}
    return {"started_monotonic_ns": started, "ended_monotonic_ns": time.monotonic_ns(), "samples": samples}


def surviving_write_paths(plan):
    for gateway in plan.live_gateways:
        yield gateway, plan.cell, plan.source, plan.successor
    for gateway, (cell, owner) in zip(plan.live_gateways, plan.unaffected_cells.items(), strict=True):
        yield gateway, cell, owner, owner


def exercise(args, mesh, token, plan, report):
    output = args.output
    baseline_path = output / "quorum-before.json"
    audit_args = SimpleNamespace(store=plan.voters, failed=None, before=None, etcdctl=args.etcdctl,
                                 ca=args.store_ca_file, cert=args.store_cert_file, key=args.store_key_file)
    tls_args = store_tls_arguments(args, plan.voters)
    live_stores = tuple(url for url in plan.voters if url != plan.failed_voter)
    gateway_args = SimpleNamespace(**{**vars(args), "output": output / "gateway-fault",
        "gateway": plan.live_gateways[0], "source": plan.source, "source_endpoint": plan.source_endpoint,
        "successor": plan.successor, "successor_endpoint": plan.successor_endpoint, "store": ",".join(live_stores),
        "local_smoke": False, "allow_plaintext": False, "fixture_placement": None})
    assignment = configure(gateway_args, mesh)

    def read(endpoint, selections):
        return read_receipts(args, mesh, tls_args, endpoint, selections)

    baseline = audit_quorum(audit_args)
    save_json(baseline_path, baseline)
    original = quorum_receipt_scope(baseline)
    if baseline["quorum"]["leader_id"] != original["member_ids"][plan.failed_voter]:
        raise ValueError("the target voter must be the observed Leader at the baseline")

    lost = gateway_input_at(plan.failed_gateway, plan.cell, mesh, token, args.request_timeout)
    old = audit_session_receipts(mesh, original, lost, plan.source, read)
    report.update(lost_session=lost, lost_receipts_before=old)
    seen = {lost["entity"]}

    def audit_write_path(endpoint, cell, owner, quorum, earliest, *, after_revision=0):
        session = gateway_input_at(endpoint, cell, mesh, token, args.request_timeout)
        if (session["entity"] in seen or session["endpoint"] != endpoint or session["cell"] != cell
                or not earliest <= session["joined_monotonic_ns"] <= session["input_ack_monotonic_ns"]):
            raise ValueError("the Gateway did not establish an independent session on the expected write path")
        seen.add(session["entity"])
        session["receipts"] = audit_session_receipts(mesh, quorum, session, owner, read, after_revision=after_revision)
        return session

    def before_fault():
        armed = audit_quorum(audit_args)
        save_json(output / "quorum-armed.json", armed)
        if armed["quorum"] != baseline["quorum"] or armed["resolved"] != baseline["resolved"]:
            raise ValueError("the original membership, addresses or Leader changed before the fault permit")
        report["target_workers_tcp_armed"] = observe_target_workers(plan, reachable=True)
        started = time.monotonic_ns()
        sessions = []
        for endpoint, cell, owner, _ in surviving_write_paths(plan):
            try:
                sessions.append(audit_write_path(endpoint, cell, owner, original, started))
            except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
                raise ValueError(f"pre-fault write path {endpoint} to Cell {cell} failed: {error}") from error
        report["armed_write_paths"] = {"started_monotonic_ns": started, "ended_monotonic_ns": time.monotonic_ns(),
                                      "sessions": sessions}

    def after_fault():
        report["target_roles_tcp_at_fault"] = observe_fault_boundary(plan)

    gateway_run(gateway_args, mesh, token, assignment, before_fault=before_fault, after_fault=after_fault)
    verified = verify_run(gateway_args.output, world=mesh["world"], space=mesh["space"])
    permit = json.loads((gateway_args.output / "fault-permit.json").read_text())
    recovery = json.loads((gateway_args.output / "recovery.json").read_text())
    timeline = recovery["timeline"]
    boundary = report["target_roles_tcp_at_fault"]
    if not (timeline["operator_applied_observed_ns"] <= boundary["started_monotonic_ns"] <= boundary["ended_monotonic_ns"]
            <= timeline["source_unavailable_ns"]):
        raise ValueError("target role outage evidence did not precede original session recovery probes")
    if lost["input_ack_monotonic_ns"] > permit["permit_monotonic_ns"] or recovery["player"] in seen:
        raise ValueError("the lost Gateway session must be distinct and acknowledged before the fault permit")
    seen.add(recovery["player"])
    report["continuity"] = verified

    audit_args.failed, audit_args.before = plan.failed_voter, baseline_path
    observed = audit_quorum(audit_args)
    save_json(output / "quorum-after.json", observed)
    surviving = quorum_receipt_scope(observed)
    if resolve_stores(plan.live_gateways) != {url: plan.gateway_addresses[url] for url in plan.live_gateways}:
        raise ValueError("a surviving Gateway no longer resolves to its original domain address")
    offline = gateway_offline_at(plan.failed_gateway)
    retained = audit_session_receipts(mesh, surviving, lost, plan.source, read)
    if any(retained[endpoint]["receipts"] != old[endpoint]["receipts"] for endpoint in live_stores):
        raise ValueError("an acknowledged input at the lost Gateway was changed or lost")
    report.update(failed_gateway_before_new_sessions=offline, lost_receipts_after=retained)
    failed_ips = plan.gateway_addresses[plan.failed_gateway]
    report["failed_gateway_original_tcp_before"] = observe_unreachable(plan.failed_gateway, failed_ips)
    report["target_workers_tcp_before_new_sessions"] = observe_target_workers(plan, reachable=False)

    cut = recovery["after"]["record_revision"]
    report["new_sessions"] = {}
    report["unaffected_cell_sessions"] = {}
    for endpoint, cell, _, owner in surviving_write_paths(plan):
        session = audit_write_path(endpoint, cell, owner, surviving, offline["end_ns"], after_revision=cut)
        if cell == plan.cell:
            report["new_sessions"][endpoint] = session
        else:
            report["unaffected_cell_sessions"][cell] = session
    report["failed_gateway_after_new_sessions"] = gateway_offline_at(plan.failed_gateway)
    report["failed_gateway_original_tcp_after"] = observe_unreachable(plan.failed_gateway, failed_ips)
    report["target_workers_tcp_after_new_sessions"] = observe_target_workers(plan, reachable=False)
    save_json(output / "quorum-final.json", audit_quorum(audit_args))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("topology", "mesh", "output", "join-token-file", "http-ca-file", "store-ca-file",
                 "store-cert-file", "store-key-file", "worldctl"):
        parser.add_argument(f"--{name}", required=True, type=Path)
    parser.add_argument("--test-world", required=True)
    parser.add_argument("--failed-domain", required=True, choices="abc")
    parser.add_argument("--etcdctl", default="etcdctl")
    parser.add_argument("--arm-timeout", type=int, default=120)
    parser.add_argument("--recovery-timeout", type=int, default=30)
    parser.add_argument("--request-timeout", type=float, default=4)
    parser.add_argument("--max-recovery-ms", type=int)
    parser.set_defaults(probe_ms=100)
    args = parser.parse_args()
    mesh, token = {}, ""
    try:
        if (not 1 <= args.arm_timeout <= 600 or not 1 <= args.recovery_timeout <= 300
                or not math.isfinite(args.request_timeout) or not 0.1 <= args.request_timeout <= 5
                or (args.max_recovery_ms is not None and args.max_recovery_ms <= 0)):
            raise ValueError("invalid probe or recovery deadline")
        args.worldctl = args.worldctl.resolve()
        if not args.worldctl.is_file() or not os.access(args.worldctl, os.X_OK):
            raise ValueError("provide the built worldctl executable")
        config = json.loads(read_private(args.mesh, 1 << 20))
        topology = json.loads(read_private(args.topology, 1 << 20))
        if not isinstance(config, dict) or not isinstance(topology, dict):
            raise ValueError("the Mesh and topology must be JSON objects")
        if any(key in config and not isinstance(config[key], str) for key in ("secret", "client_token", "admin_token")):
            raise ValueError("Mesh credentials must be strings")
        mesh = config
        token = read_private(args.join_token_file, 4096).decode().strip()
        if not token or any(char.isspace() for char in token):
            raise ValueError("join token file must contain one nonempty credential")
        plan = fault_plan(args.test_world, mesh, topology, args.failed_domain)
        context = ssl.create_default_context(cafile=str(args.http_ca_file))
        remote_acceptance.OPENER = build_opener(HTTPSHandler(context=context), NoRedirect(), ProxyHandler({}))
        os.umask(0o077)
        args.output = args.output.resolve()
        args.output.mkdir(mode=0o700)
        report_path = args.output / "host-loss.json"
        report = {"evidence_version": 2, "status": "started", "scope": "operator_observed_domain_endpoint_outage",
                  "physical_host_verification": "not_observed", "world": mesh["world"], "space": mesh["space"],
                  "failed_domain": args.failed_domain, "plan": vars(plan), "started_at": utcnow()}
        save_json(report_path, report)
        try:
            exercise(args, mesh, token, plan, report)
            report["status"] = "passed"
        except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
            report.update(status="failed", error=redacted(error, mesh, token))
            raise
        finally:
            report["finished_at"] = utcnow()
            save_json(report_path, report)
        print(report_path, flush=True)
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, "host loss acceptance: " + redacted(error, mesh, token) + "\n")


if __name__ == "__main__":
    main()
