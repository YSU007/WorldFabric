#!/usr/bin/env python3
"""Hard-stop each logical host in disposable three-voter Docker fixtures."""

import argparse
import base64
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

from gateway_recovery_acceptance import operation_id
from loaded_recovery_experiment import mount
from multihost_tls_fixture import HOST_FAULT_GROUPS, HOST_GROUP_GATEWAYS, stage
from multihost_tls_smoke import Bridge, PYTHON, ROOT, STORES, build_bins, digests, gateway_fault, platform, require, run
from reconcile_checkpoint_receipts import validate_scope
from remote_acceptance import save_json


READY = """
import json
from pathlib import Path
import sys
from multihost_tls_probe import ProbeError, remaining, wait_for
from remote_acceptance import request

mesh = json.loads(Path('/audit/mesh.json').read_text())
expected = json.loads(sys.argv[1])

def check(deadline):
    members = None
    for node, endpoint in expected.items():
        request(endpoint, '/readyz', limit=4096, timeout=min(2, remaining(deadline)))
        discovery = json.loads(request(endpoint, '/internal/v3/discover', mesh['secret'], {},
                                       limit=1 << 20, timeout=min(2, remaining(deadline))))
        topology = discovery['topology']
        active = {row['cell']: row for row in topology['assignments']}
        if (topology['bounds'] != mesh['bounds'] or active != {row['cell']: row for row in mesh['assignments']}
                or topology.get('durable_sticky_ownership') is not True):
            raise ProbeError('unexpected initial topology')
        live = discovery['members']
        if len(live) != len(expected) or {x['node']: x['endpoint'] for x in live} != expected:
            raise ProbeError('incomplete Worker group registration')
        observed = {x['node']: {'incarnation': x['incarnation'], 'cell': x['cell']} for x in live}
        if any(not x['incarnation'] for x in observed.values()) or (members is not None and observed != members):
            raise ProbeError('Worker instances did not agree across endpoints')
        members = observed
    return members

print(json.dumps(wait_for('six Worker role registrations', check)))
"""
ETCD_TLS = ("--cacert=/audit/store-ca.pem", "--cert=/audit/store-client.pem", "--key=/audit/store-client.key",
            "--write-out=json", "--dial-timeout=2s", "--command-timeout=3s")
WORLDCTL_TLS = ("-store-ca-file", "/audit/store-ca.pem", "-store-cert-file", "/audit/store-client.pem",
                "-store-key-file", "/audit/store-client.key")


def roles_by_group(gateway_per_group):
    if gateway_per_group:
        return {group: (*roles, HOST_GROUP_GATEWAYS[group]) for group, roles in HOST_FAULT_GROUPS.items()}
    return HOST_FAULT_GROUPS


def verify_majority(before, after, failed):
    original = before["member_ids"]
    expected = {endpoint: member for endpoint, member in original.items() if endpoint != failed}
    require(len(original) == 3 and failed in original and len(set(original.values())) == 3,
            "the original quorum is not three distinct voters")
    require(after["cluster_id"] == before["cluster_id"] and after["member_ids"] == expected,
            "survivors do not form the original quorum")
    require(set(after["linearizable_health"]) == set(expected) and after["leader_id"] in expected.values(),
            "the original majority did not regain linearizable health")


def exact_receipt(response, key, value, revision, cluster, voter):
    rows = response.get("kvs", [])
    require(response.get("count") == 1 and len(rows) == 1, "expected one durable key from the selected voter")
    header = response["header"]
    item, = rows
    require(str(header["cluster_id"]) == cluster and str(header["member_id"]) == voter,
            "durable read was not served by the intended original voter")
    require(base64.b64decode(item["key"], validate=True).decode() == key and
            base64.b64decode(item["value"], validate=True).decode() == value and
            item["create_revision"] == item["mod_revision"] == revision and item["version"] == 1 and
            header["revision"] >= revision, "durable value or revision differs from the acknowledged write")
    return {"revision": revision, "serving_member_id": voter}


def etcd(bridge, endpoint, *args):
    return json.loads(run(*bridge.audit_command("/fixture/bin/etcdctl", f"--endpoints={endpoint}", *ETCD_TLS, *args),
                          timeout=6))


def ensure_leader(bridge, endpoints, initial, target):
    if initial["leader_endpoint"] == target:
        return initial
    target_id = format(int(initial["member_ids"][target]), "x")
    run(*bridge.audit_command("/fixture/bin/etcdctl", f"--endpoints={initial['leader_endpoint']}",
                              *ETCD_TLS, "move-leader", target_id), timeout=6)
    current = bridge.probe("quorum", "--stores", ",".join(endpoints))
    require(current["cluster_id"] == initial["cluster_id"] and current["member_ids"] == initial["member_ids"] and
            current["leader_endpoint"] == target, "the planned fault group did not establish leadership")
    return current


def confirm_writes(bridge, tag, quorum):
    cluster, members = quorum["cluster_id"], quorum["member_ids"]
    writes = {}
    for index, writer in enumerate(members, start=1):
        key = f"/dwe-host-loss/{tag}/{index}"
        value = uuid4().hex
        put = etcd(bridge, writer, "put", key, value)
        header = put["header"]
        revision = header["revision"]
        require(type(revision) is int and revision > 0 and str(header["cluster_id"]) == cluster,
                "surviving voter did not acknowledge the fixture write")
        reads = {}
        for endpoint, member in members.items():
            read = etcd(bridge, endpoint, "get", key)
            reads[endpoint] = {**exact_receipt(read, key, value, revision, cluster, member), "response": read}
        writes[writer] = {"key": key, "value": value, "put_response": put,
                          "confirmed_revision": revision, "linearizable_reads": reads}
    require(len({row["confirmed_revision"] for row in writes.values()}) == len(members),
            "independent writes did not advance distinct revisions")
    return writes


def check_containers(bridge, initial, killed):
    dead = {row["role"]: row["container_id"] for row in killed}
    require(set(dead) <= set(initial) and all(initial[name]["container_id"] == cid for name, cid in dead.items()),
            "the stopped containers are outside the initial fixture")
    survivors = {}
    for name, prior in initial.items():
        if name not in dead:
            cid, state, _ = bridge.inspect(name)
            require(cid == prior["container_id"] and state["Running"] and state["Pid"] == prior["pid"],
                    f"surviving role {name} stopped or restarted")
            survivors[name] = cid
    return survivors


def gateway_input(bridge, role, cell):
    session = bridge.probe("gateway-input", "--gateway", role.name, "--cell", cell)
    require(session["endpoint"] == f"https://{role.alias}:8443" and session["cell"] == cell and
            0 < session["joined_monotonic_ns"] <= session["input_ack_monotonic_ns"],
            "Gateway session evidence does not bind the admitted endpoint or input chronology")
    return session


def audit_gateway_receipts(bridge, mesh, quorum, session, owner, *, after_revision=0):
    world, space = mesh["world"], mesh["space"]
    require(session["scope"] == {"world": world, "space": space} and type(session["entity"]) is int
            and session["entity"] > 0 and len(session["input_ids"]) == 2, "unexpected Gateway session scope")
    player = session["entity"]
    keys = tuple((player, operation_id(player, input_id)) for input_id in session["input_ids"])
    selections = tuple(argument for entity, id_ in keys for argument in ("-receipt", f"{entity}:{id_}"))
    require(len(quorum["member_ids"]) in (2, 3), "Gateway receipt verification requires the original voting majority")
    snapshots = {}
    matched = None
    for endpoint, member in quorum["member_ids"].items():
        probe = json.loads(run(*bridge.audit_command(
            "/fixture/bin/worldctl", "inspect-receipts", "-world", world, "-space", space, "-store", endpoint,
            "-timeout", "5s", *WORLDCTL_TLS, *selections), timeout=7))
        require(probe.get("member_id") == member, "Gateway receipt read used a different original voter")
        entries = validate_scope(probe, "Gateway receipt inspection", after_revision)
        require((probe["world"], probe["space"], probe["cluster_id"]) == (world, space, quorum["cluster_id"])
                and tuple(entries) == keys, "Gateway receipt read came from a different scope, cluster or selection")
        walk, hold = entries.values()
        require(all(row["found"] and row["outcome"] == "applied" and row["owner"] == owner
                    for row in (walk, hold)) and walk["epoch"] == hold["epoch"] and
                after_revision < walk["revision"] < hold["revision"],
                "Gateway input acknowledgements lack ordered applied receipts at the expected authority")
        require(matched is None or matched == entries, "independent voters returned different Gateway receipts")
        matched = entries
        snapshots[endpoint] = probe
    return snapshots


def exercise(bridge, scratch, output, group, result, *, gateway_per_group=False):
    subnet = bridge.create_network()
    mesh, roles = stage(ROOT, scratch, subnet, bridge.tag, host_fault_groups=True, gateway_per_group=gateway_per_group)
    services = {role.name: role for role in roles}
    result.update(world=mesh["world"], space=mesh["space"], fault_group=group,
                  network={"id": bridge.network, "subnet": str(subnet), "internal": True})
    names = roles_by_group(gateway_per_group)[group]
    failed_voter, primary, _ = HOST_FAULT_GROUPS[group]
    standby = f"spare-{primary}"
    audit = bridge.start_audit(subnet, scratch, extra_mounts=(mount("bind", output, "/evidence"),))
    result["etcd_version"] = run(*bridge.audit_command("/fixture/bin/etcd", "--version"))
    bridge.start_roles((services[name] for name in STORES), scratch)
    urls = {name: f"https://{services[name].alias}:2379" for name in STORES}
    initial_quorum = bridge.probe("quorum", "--stores", ",".join(urls.values()))
    result["quorum_initial"] = initial_quorum
    before = ensure_leader(bridge, urls.values(), initial_quorum, urls[failed_voter])
    result["quorum_before"] = before
    bridge.start_roles((role for role in roles if role.name not in STORES), scratch)
    workers = {role.name: f"https://{role.alias}:8443" for role in roles if role.container_config == "/etc/dwe/worker"}
    result["workers_before"] = json.loads(run(*bridge.audit_command(
        "env", "PYTHONPATH=/tools", "python3", "-B", "-c", READY, json.dumps(workers)), timeout=35))
    addresses = {role.name: (role.alias, role.address) for role in roles}
    addresses["audit"] = audit
    initial = bridge.namespaces(addresses)
    result["containers_before"] = initial

    gateway = "gateway"
    if gateway_per_group:
        lost_gateway = HOST_GROUP_GATEWAYS[group]
        surviving_gateways = tuple(role for role in HOST_GROUP_GATEWAYS.values() if role != lost_gateway)
        gateway = surviving_gateways[0]
        ingress = {"lost_gateway_role": lost_gateway, "continuing_gateway_role": gateway,
                   "surviving_gateway_roles": surviving_gateways}
        result["ingress"] = ingress
        lost_session = gateway_input(bridge, services[lost_gateway], primary)
        ingress["lost_session_before"] = lost_session
        lost_receipts = audit_gateway_receipts(bridge, mesh, before, lost_session, primary)
        ingress["lost_receipts_before"] = lost_receipts

    def observe(event, evidence):
        if event == "armed":
            armed = bridge.probe("quorum", "--stores", ",".join(urls.values()))
            require(armed["cluster_id"] == before["cluster_id"] and armed["member_ids"] == before["member_ids"] and
                    armed["leader_endpoint"] == urls[failed_voter], "armed fault group does not hold leadership")
            result["quorum_armed"] = armed
            if gateway_per_group:
                require(evidence["player"] != lost_session["entity"], "lost and continuing Gateways share a test actor")
                ingress["continuing_session_entity"] = evidence["player"]
        elif event == "permitted" and gateway_per_group:
            permit_ns = evidence["permit_monotonic_ns"]
            require(lost_session["input_ack_monotonic_ns"] <= permit_ns, "lost Gateway input did not precede the fault permit")
            ingress["fault_permit_monotonic_ns"] = permit_ns
        elif event == "killed":
            result["fault"] = evidence["group"]

    live = tuple(url for name, url in urls.items() if name != failed_voter)
    recovery = gateway_fault(bridge, services, mesh, live, output, source_name=primary,
                             successor_name=standby, group=names, observe=observe, gateway_name=gateway)
    killed = recovery["fault"]["group"]
    require(tuple(item["role"] for item in killed) == names, "the requested group was not fully stopped")
    result.update(gateway_recovery=recovery, surviving_containers=check_containers(bridge, initial, killed))

    after = bridge.probe("quorum", "--stores", ",".join(live))
    verify_majority(before, after, urls[failed_voter])
    require(after["leader_id"] != before["leader_id"], "the planned leader did not leave the quorum")
    result["quorum_after"] = after
    result["writes_after"] = confirm_writes(bridge, bridge.tag, after)
    if gateway_per_group:
        offline = bridge.probe("gateway-offline", "--gateway", lost_gateway)
        require(offline["endpoint"] == lost_session["endpoint"] and offline["outcome"] == "transport_unavailable" and
                ingress["fault_permit_monotonic_ns"] <= offline["start_ns"], "lost Gateway endpoint was not proved offline")
        ingress["lost_gateway_after"] = offline
        retained = audit_gateway_receipts(bridge, mesh, after, lost_session, primary)
        expected = next(iter(lost_receipts.values()))["receipts"]
        require(all(proof["receipts"] == expected for proof in retained.values()), "lost Gateway input receipts changed")
        ingress["lost_receipts_after"] = retained
        new_sessions = ingress["new_sessions"] = {}
        seen = {lost_session["entity"], ingress["continuing_session_entity"]}
        floor = max(write["confirmed_revision"] for write in result["writes_after"].values())
        for entry in surviving_gateways:
            session = gateway_input(bridge, services[entry], primary)
            require(session["entity"] not in seen and offline["end_ns"] <= session["joined_monotonic_ns"],
                    "surviving Gateway did not accept an independent new session after the fault")
            seen.add(session["entity"])
            new_sessions[entry] = session
            session["receipts"] = audit_gateway_receipts(bridge, mesh, after, session, standby, after_revision=floor)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd-bin-dir", type=Path, required=True, help="directory with pinned Linux etcd and etcdctl")
    parser.add_argument("--output", type=Path, required=True, help="new private evidence directory")
    parser.add_argument("--gateway-per-group", action="store_true", help="lose a Gateway with each fault group")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    groups = roles_by_group(args.gateway_per_group)
    result = {"status": "failed", "scope": "logical_host_groups_on_one_local_docker_bridge",
              "fault_kind": "whole_group_sigkill", "group_roles": groups, "cases": {}}
    if args.gateway_per_group:
        result["gateway_mode"] = "one_ingress_per_group"
    try:
        os.umask(0o077)
        docker_platform = platform()
        result.update(platform=docker_platform, commit=run("git", "rev-parse", "HEAD"),
                      tracked_dirty=bool(run("git", "status", "--porcelain", "--untracked-files=no")),
                      python_image=PYTHON, go_version=run("go", "version"),
                      docker_version=run("docker", "version", "--format", "{{.Server.Version}}"))
        with TemporaryDirectory(prefix="dwe-container-host-loss-", dir=output.parent) as temporary:
            scratch = Path(temporary)
            binary = build_bins(scratch, args.etcd_bin_dir.resolve(), docker_platform)
            result["binary_sha256"] = digests(binary)
            for group in groups:
                case_dir, case_scratch = output / group, scratch / group
                case_dir.mkdir(mode=0o700)
                case = {"status": "failed"}
                result["cases"][group] = case
                bridge = Bridge(f"dwe-host-loss-{group}-{uuid4().hex}", docker_platform, binary)
                try:
                    exercise(bridge, case_scratch, case_dir, group, case, gateway_per_group=args.gateway_per_group)
                finally:
                    bridge.cleanup()
                    case["cleaned"] = True
                case["status"] = "passed"
        clusters = {value["quorum_before"]["cluster_id"] for value in result["cases"].values()}
        require(len(clusters) == len(groups), "fault cases reused one logical etcd cluster")
        result["status"] = "passed"
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as err:
        result["error"] = str(err)
        parser.exit(1, f"local container host loss: {err}. Evidence: {output}\n")
    finally:
        save_json(output / "container-host-loss.json", result)
    print(output / "container-host-loss.json")


if __name__ == "__main__":
    main()
