#!/usr/bin/env python3
"""Exercise native mTLS checkpoint recovery on two disposable local bridges."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from loaded_recovery_experiment import mount
from multihost_tls_fixture import stage
from multihost_tls_smoke import Bridge, OWNER, PYTHON, ROOT, STORES, build_bins, digests, platform, require, run
from reconcile_checkpoint_receipts import reconcile
from remote_acceptance import save_json


PROBE = ("python3", "-B", "/tools/multihost_tls_checkpoint_probe.py")
REVISION_BUMP = 1_000_000


def probe(bridge, *arguments):
    return json.loads(run(*bridge.audit_command(*PROBE, *arguments), timeout=55))


def quorum(bridge, roles):
    endpoints = {f"https://{roles[name].alias}:2379": roles[name].address for name in STORES}
    observed = bridge.probe("quorum", "--stores", ",".join(endpoints))
    require(observed["resolved"] == endpoints, "resolved voter addresses do not match the configured bridge")
    return observed


def namespaces(bridge, roles, audit):
    return bridge.namespaces({**{name: (role.alias, role.address) for name, role in roles.items()}, "audit": audit})


def checkpoint(source, endpoint, backup):
    options = ("--env", "ETCDCTL=/fixture/bin/etcdctl", "--env", "ETCDUTL=/fixture/bin/etcdutl",
               "--env", "ETCDCTL_CACERT=/audit/store-ca.pem", "--env", "ETCDCTL_CERT=/audit/store-client.pem",
               "--env", "ETCDCTL_KEY=/audit/store-client.key", "--env", "CHECKPOINT_TIMEOUT=15s")
    action = ("/tools/checkpoint.sh", "save", endpoint, "/checkpoint/cut")
    run("docker", "exec", *options, source.ids["audit"], *action, timeout=35)
    return json.loads((backup / "cut/status.json").read_text())


def restore_voters(bridge, roles, backup, data_root):
    # A single offline container prepares each member's data with the same cut and new cluster token.
    data_root.mkdir(mode=0o700)
    paths = {}
    args = ("docker", "run", "--rm", "--pull", "never", "--platform", bridge.platform, "--network", "none",
            "--label", f"{OWNER}={bridge.tag}", "--user", f"{os.getuid()}:{os.getgid()}",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only", "--tmpfs", "/tmp:mode=1777,size=16m",
            "--env", "ETCDUTL=/fixture/bin/etcdutl", "--mount", mount("bind", bridge.binary, "/fixture/bin", "readonly"),
            "--mount", mount("bind", ROOT / "tools", "/tools", "readonly"),
            "--mount", mount("bind", backup / "cut", "/cut", "readonly"), "--mount", mount("bind", data_root, "/restored"),
            "--entrypoint", "/tools/checkpoint.sh", PYTHON)
    for name in STORES:
        role = roles[name]
        env = dict(line.split("=", 1) for line in role.env_file.read_text().splitlines())
        run(*args, "restore", "/cut/snapshot.db", "/restored/" + name, env["ETCD_NAME"],
            env["ETCD_INITIAL_ADVERTISE_PEER_URLS"], env["ETCD_INITIAL_CLUSTER"], env["ETCD_INITIAL_CLUSTER_TOKEN"],
            "--bump-revision", str(REVISION_BUMP), timeout=35)
        paths[name] = data_root / name
    return paths


def verify_cut(result, selected):
    status, source, restored = (result[name] for name in ("checkpoint", "source_receipts", "restored_receipts"))
    proof = reconcile(status, source, restored)
    require(proof["retained"] == proof["missing_after_cut"] == 1,
            "exactly one selected receipt on each side of the checkpoint cut is required")
    before, after = source["receipts"]
    require([(row["entity"], row["id"]) for row in (before, after)] == selected,
            "source audit receipts do not bind the acknowledged seed operations")
    require(before["revision"] <= status["revision"] < after["revision"] <= source["snapshot_revision"],
            "the receipt revisions do not straddle the saved cut")
    require(restored["snapshot_revision"] >= status["revision"] + REVISION_BUMP and
            restored["snapshot_revision"] > source["snapshot_revision"], "restored etcd revision did not exceed the cut and old horizon")
    require(source["cluster_id"] == result["source_quorum"]["cluster_id"] and
            restored["cluster_id"] == result["restored_quorum"]["cluster_id"] and
            source["cluster_id"] != restored["cluster_id"], "the receipt reports do not bind the actual old and new voter sets")
    return proof


def exhaust_source(bridge, roles):
    writers = [name for name in roles if name not in STORES]
    return [bridge.kill(name) for name in (*writers, *STORES)]


def trust_fingerprints(stage_root):
    public = ("store-ca.pem", "raft-ca.pem", "http-ca.pem")
    return {name: hashlib.sha256((stage_root / "audit" / name).read_bytes()).hexdigest() for name in public}


def exercise(source, target, scratch, result):
    timeline = result["monotonic_timeline_ns"] = {}
    source_net = source.create_network()
    target_net = target.create_network()
    require(not source_net.overlaps(target_net), "the source and restored bridges share an address range")
    result["networks"] = {"source": {"id": source.network, "subnet": str(source_net)},
                          "restored": {"id": target.network, "subnet": str(target_net)}}
    source_root, target_root = scratch / "source", scratch / "target"
    mesh, original_roles = stage(ROOT, source_root, source_net, source.tag)
    _, replacement_roles = stage(ROOT, target_root, target_net, target.tag, world=mesh["world"])
    old = {role.name: role for role in original_roles}
    new = {role.name: role for role in replacement_roles}
    result["world"] = mesh["world"]
    result["space"] = mesh["space"]
    old_trust, new_trust = (trust_fingerprints(root) for root in (source_root, target_root))
    require(all(old_trust[name] != new_trust[name] for name in old_trust), "replacement reused source TLS trust")
    result["trust_sha256"] = {"source": old_trust, "restored": new_trust}

    backup = scratch / "backup"
    backup.mkdir(mode=0o700)
    source_audit = source.start_audit(source_net, source_root, extra_mounts=(mount("bind", backup, "/checkpoint"),))
    source.start_roles((old[name] for name in STORES), source_root)
    result["etcd_version"] = run(*source.audit_command("/fixture/bin/etcd", "--version"))
    result["source_quorum"] = quorum(source, old)
    source.start_roles((role for role in original_roles if role.name not in STORES), source_root)
    result["source_namespaces"] = namespaces(source, old, source_audit)

    first = probe(source, "seed", "--phase", "before")
    timeline["checkpoint_started"] = time.monotonic_ns()
    result["checkpoint"] = checkpoint(source, result["source_quorum"]["leader_endpoint"], backup)
    timeline["checkpoint_verified"] = time.monotonic_ns()
    result["checkpoint_duration_ns"] = timeline["checkpoint_verified"] - timeline["checkpoint_started"]
    snapshot = backup / "cut/snapshot.db"
    with snapshot.open("rb") as db:
        result["snapshot_sha256"] = hashlib.file_digest(db, "sha256").hexdigest()
    last = probe(source, "seed", "--phase", "after")
    selected = [(row["entity"], row["operation"]) for row in (first, last)]
    require(0 < first["entity"] < last["entity"], "the source did not issue distinct increasing witness IDs")
    ids = f"{first['entity']},{last['entity']}"
    result["source_witnesses"] = {"before_cut": first, "after_cut": last}
    result["source_receipts"] = probe(source, "audit", "--entities", ids)

    result["retired"] = exhaust_source(source, old)
    timeline["source_shutdown_confirmed"] = time.monotonic_ns()
    target_audit = target.start_audit(target_net, target_root, extra_mounts=(
        mount("bind", source_root / "audit", "/retired-audit", "readonly"),
    ))
    paths = restore_voters(target, new, backup, scratch / "replacement-data")
    timeline["offline_restore_completed"] = time.monotonic_ns()
    target.start_roles((new[name] for name in STORES), target_root, restored_data=paths)
    result["restored_quorum"] = quorum(target, new)
    timeline["replacement_quorum_observed"] = time.monotonic_ns()
    result["elapsed_to_replacement_quorum_ns"] = timeline["replacement_quorum_observed"] - timeline["source_shutdown_confirmed"]
    result["retired_credentials"] = probe(target, "retired-credentials")
    result["restored_receipts_before_workers"] = all(name not in target.ids for name in new if name not in STORES)
    require(result["restored_receipts_before_workers"], "cannot audit the restored cut after starting new Workers")
    result["restored_receipts"] = probe(target, "audit", "--entities", ids)
    result["reconciliation"] = verify_cut(result, selected)
    floor = result["entity_id_floor"] = probe(target, "reserve", "--floor", str(last["entity"]))
    require(floor["requested_floor"] == last["entity"] and floor["reserved_floor"] >= floor["requested_floor"],
            "recovery did not reserve the previously issued EntityID range")
    timeline["entity_id_floor_reserved"] = time.monotonic_ns()

    target.start_roles((role for role in replacement_roles if role.name not in STORES), target_root)
    timeline["replacement_workers_started"] = time.monotonic_ns()
    result["restored_namespaces"] = namespaces(target, new, target_audit)
    source_ns, restored_ns = (result[label] for label in ("source_namespaces", "restored_namespaces"))
    for field in ("container_id", "sandbox_id", "address"):
        require(not {row[field] for row in source_ns.values()} & {row[field] for row in restored_ns.values()},
                f"source and restored namespaces share {field}")
    # Linux may reuse the inode of a destroyed namespace. Compare kernel
    # namespace identities while the source audit and restored roles are live.
    audit_ns = source.namespaces({"audit": source_audit})["audit"]["network_namespace"]
    require(audit_ns == source_ns["audit"]["network_namespace"] and
            audit_ns not in {row["network_namespace"] for row in restored_ns.values()},
            "the live source audit namespace changed or is shared with a restored role")
    result["new_write"] = probe(target, "resume", "--floor", str(floor["reserved_floor"]), "--retained", str(first["entity"]))
    timeline["replacement_write_observed"] = time.monotonic_ns()
    result["elapsed_to_new_write_ns"] = timeline["replacement_write_observed"] - timeline["source_shutdown_confirmed"]
    for key in ("source_worker_incarnation", "target_worker_incarnation"):
        require(result["new_write"][key] != last[key], "a restored Worker reused a retired incarnation")
    require(result["new_write"]["retained"]["epoch"] == first["target_epoch"] + 1,
            "a restored entity did not advance to the replacement authority epoch")
    result["receipts_after_new_write"] = probe(target, "audit", "--entities", ids)
    require(result["receipts_after_new_write"]["receipts"] == result["restored_receipts"]["receipts"],
            "resuming the World changed a selected snapshot receipt or reused an identifier")
    require(all(not source.inspect(row["role"])[1]["Running"] for row in result["retired"]),
            "an old source process came back during the recovery")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd-bin-dir", type=Path, required=True, help="directory with pinned Linux etcd, etcdctl and etcdutl")
    parser.add_argument("--output", type=Path, required=True, help="new private evidence directory")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    tag = "dwe-tls-checkpoint-" + uuid4().hex
    result = {"status": "failed", "scope": "local_docker_restore_across_distinct_tls_bridges", "revision_bump": REVISION_BUMP}
    try:
        os.umask(0o077)
        docker_platform = platform()
        result.update(platform=docker_platform, docker_version=run("docker", "version", "--format", "{{.Server.Version}}"),
                      commit=run("git", "rev-parse", "HEAD"), go_version=run("go", "version"), python_image=PYTHON,
                      tracked_dirty=bool(run("git", "status", "--porcelain", "--untracked-files=no")))
        with TemporaryDirectory(prefix="dwe-tls-checkpoint-", dir=output.parent) as temporary:
            scratch = Path(temporary)
            etcd = args.etcd_bin_dir.resolve()
            binary = build_bins(scratch, etcd, docker_platform)
            require((etcd / "etcdutl").is_file() and os.access(etcd / "etcdutl", os.X_OK), "provide the executable Linux etcdutl")
            shutil.copy2(etcd / "etcdutl", binary / "etcdutl")
            result["binary_sha256"] = digests(binary)
            source = Bridge(tag + "-source", docker_platform, binary)
            target = Bridge(tag + "-target", docker_platform, binary)
            try:
                exercise(source, target, scratch, result)
            finally:
                try:
                    target.cleanup()
                finally:
                    source.cleanup()
                result["cleaned"] = True
        result["status"] = "passed"
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as err:
        result["error"] = str(err)
        parser.exit(1, f"multi-host TLS checkpoint: {err}. Evidence: {output}\n")
    finally:
        save_json(output / "multihost-tls-checkpoint.json", result)
    print(output / "multihost-tls-checkpoint.json")


if __name__ == "__main__":
    main()
