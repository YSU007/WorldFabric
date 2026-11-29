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

from loaded_recovery_experiment import mount
from multihost_tls_fixture import HOST_FAULT_GROUPS, stage
from multihost_tls_smoke import Bridge, PYTHON, ROOT, STORES, build_bins, digests, gateway_fault, platform, require, run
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


def exercise(bridge, scratch, output, group, result):
    subnet = bridge.create_network()
    mesh, roles = stage(ROOT, scratch, subnet, bridge.tag, host_fault_groups=True)
    services = {role.name: role for role in roles}
    result.update(world=mesh["world"], space=mesh["space"], fault_group=group,
                  network={"id": bridge.network, "subnet": str(subnet), "internal": True})
    names = HOST_FAULT_GROUPS[group]
    failed_voter, primary, _ = names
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
    workers = {role.name: f"https://{role.alias}:8443" for role in roles if role.name not in (*STORES, "gateway")}
    result["workers_before"] = json.loads(run(*bridge.audit_command(
        "env", "PYTHONPATH=/tools", "python3", "-B", "-c", READY, json.dumps(workers)), timeout=35))
    addresses = {role.name: (role.alias, role.address) for role in roles}
    addresses["audit"] = audit
    initial = bridge.namespaces(addresses)
    result["containers_before"] = initial

    def observe(event, evidence):
        if event == "armed":
            armed = bridge.probe("quorum", "--stores", ",".join(urls.values()))
            require(armed["cluster_id"] == before["cluster_id"] and armed["member_ids"] == before["member_ids"] and
                    armed["leader_endpoint"] == urls[failed_voter], "armed fault group does not hold leadership")
            result["quorum_armed"] = armed
        elif event == "killed":
            result["fault"] = evidence["group"]

    live = tuple(url for name, url in urls.items() if name != failed_voter)
    recovery = gateway_fault(bridge, services, mesh, live, output, source_name=primary,
                             successor_name=standby, group=names, observe=observe)
    killed = recovery["fault"]["group"]
    require(tuple(item["role"] for item in killed) == names, "the requested group was not fully stopped")
    result.update(gateway_recovery=recovery, surviving_containers=check_containers(bridge, initial, killed))

    after = bridge.probe("quorum", "--stores", ",".join(live))
    verify_majority(before, after, urls[failed_voter])
    require(after["leader_id"] != before["leader_id"], "the planned leader did not leave the quorum")
    result["quorum_after"] = after
    result["writes_after"] = confirm_writes(bridge, bridge.tag, after)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd-bin-dir", type=Path, required=True, help="directory with pinned Linux etcd and etcdctl")
    parser.add_argument("--output", type=Path, required=True, help="new private evidence directory")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    result = {"status": "failed", "scope": "logical_host_groups_on_one_local_docker_bridge",
              "fault_kind": "whole_group_sigkill", "group_roles": HOST_FAULT_GROUPS, "cases": {}}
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
            for group in HOST_FAULT_GROUPS:
                case_dir, case_scratch = output / group, scratch / group
                case_dir.mkdir(mode=0o700)
                case = {"status": "failed"}
                result["cases"][group] = case
                bridge = Bridge(f"dwe-host-loss-{group}-{uuid4().hex}", docker_platform, binary)
                try:
                    exercise(bridge, case_scratch, case_dir, group, case)
                finally:
                    bridge.cleanup()
                    case["cleaned"] = True
                case["status"] = "passed"
        clusters = {value["quorum_before"]["cluster_id"] for value in result["cases"].values()}
        require(len(clusters) == len(HOST_FAULT_GROUPS), "fault cases reused one logical etcd cluster")
        result["status"] = "passed"
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as err:
        result["error"] = str(err)
        parser.exit(1, f"local container host loss: {err}. Evidence: {output}\n")
    finally:
        save_json(output / "container-host-loss.json", result)
    print(output / "container-host-loss.json")


if __name__ == "__main__":
    main()
