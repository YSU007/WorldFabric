#!/usr/bin/env python3
"""Run a loaded native TLS Worker failover on a disposable local Docker bridge."""

import argparse
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from loaded_recovery_experiment import mount
from multihost_tls_fixture import stage
from multihost_tls_smoke import Bridge, PYTHON, ROOT, STORES, build_bins, digests, gateway_fault, platform, require, run
from remote_acceptance import save_json, scrub, verify_metrics_identity
from verify_multihost_tls_loaded import verify_run


NS = 1_000_000_000
CLOCK = """
import json, time
started = time.monotonic_ns()
wall = time.time_ns()
print(json.dumps({'monotonic_ns': (started + time.monotonic_ns()) // 2, 'unix_ns': wall}))
"""
FETCH_METRICS = """
import sys
from remote_acceptance import request
sys.stdout.buffer.write(request(sys.argv[1], '/metrics', limit=2 << 20, timeout=3))
"""


@dataclass(frozen=True)
class Workload:
    entities: int
    movers: int
    observers: int
    parallelism: int
    duration_ns: int
    round_interval_ns: int
    distribution: str = "cross-all"
    balanced_crossing: bool = True


MODES = {
    "pilot": (Workload(512, 32, 32, 8, 45 * NS, 2 * NS), 15),
    "scale": (Workload(5000, 256, 256, 16, 120 * NS, 5 * NS), 35),
}


def clock(bridge):
    return json.loads(run(*bridge.audit_command("python3", "-B", "-c", CLOCK)))


def assert_live_bot(bridge):
    cid, state, _ = bridge.inspect("bot")
    require(state["Running"] and state["Pid"] > 0, "Bot did not remain live during recovery")
    return cid


def wait_start(bridge, path):
    deadline = time.monotonic() + 200
    while time.monotonic() < deadline:
        assert_live_bot(bridge)
        try:
            raw = path.read_text().strip()
            if re.fullmatch(r"[1-9][0-9]{16,19}", raw):
                return int(raw)
        except FileNotFoundError:
            pass
        time.sleep(0.25)
    raise ValueError("Bot did not start the measured workload; see bot.log")


def start_bot(bridge, mesh_dir, output, roles, subnet, workload):
    alias, address = "bot.dwe.example", str(subnet.network_address + 41)
    endpoints = ",".join(f"https://{roles[node].alias}:8443" for node in ("west", "east"))
    shell = 'umask 077; exec /fixture/bin/bot "$@" > /evidence/bot-report.json 2> /evidence/bot.log'
    argv = ("/bin/sh", "-ec", shell, "dwe-loaded-mmo", "-mesh", "/audit/mesh.json", "-worlds", endpoints,
            "-scenario", "mmo", "-distribution", workload.distribution, "-entities", str(workload.entities),
            "-observers", str(workload.observers), "-movers", str(workload.movers), "-duration", f"{workload.duration_ns}ns",
            "-round-interval", f"{workload.round_interval_ns}ns", "-seed", "42", "-aoi-limit", "512", "-batch-aoi",
            "-parallelism", str(workload.parallelism), "-workload-start-file", "/evidence/bot-start")
    if workload.balanced_crossing:
        argv += ("-balanced-crossing",)
    bridge.start("bot", alias, address, argv, mounts=(mount("bind", output, "/evidence"),
                 mount("bind", mesh_dir / "audit", "/audit", "readonly")),
                 options=("--env", "SSL_CERT_FILE=/audit/http-ca.pem", "--env", "GOMAXPROCS=4"))
    return alias, address


def worker_load(bridge, role, mesh, incarnation, path):
    url = f"https://{role.alias}:9443"
    metrics = run(*bridge.audit_command("env", "PYTHONPATH=/tools", "python3", "-B", "-c", FETCH_METRICS, url))
    verify_metrics_identity(metrics, {"world": mesh["world"], "space": mesh["space"], "node": role.name,
                                      "cell": "west", "incarnation": incarnation}, required=True)
    counts = {}
    for label in ("real_entities", "active_entities"):
        rows = re.findall(rf"^dwe_world_{label} ([0-9]+)$", metrics, flags=re.MULTILINE)
        require(len(rows) == 1, f"{role.name} lacks a unique {label} gauge")
        counts[label] = int(rows[0])
    require(counts["active_entities"] <= counts["real_entities"], f"{role.name} has inconsistent load gauges")
    path.write_text(metrics + "\n")
    return counts


def observe_fault(bridge, roles, mesh, output, operator, hold_until):
    incumbent = operator["mesh_before"]["preflight"]["mesh"]["members"]["west"]["incarnation"]

    def observe(event, evidence):
        if event == "armed":
            while time.monotonic() < hold_until:
                assert_live_bot(bridge)
                time.sleep(min(0.15, max(0, hold_until - time.monotonic())))
            deadline = time.monotonic() + 12
            while True:
                assert_live_bot(bridge)
                observed = clock(bridge)["monotonic_ns"]
                counts = worker_load(bridge, roles["west"], mesh, incumbent, output / "source-at-permit.prom")
                if counts["real_entities"] >= 2 and counts["active_entities"] > 0:
                    break
                require(time.monotonic() < deadline, "west did not expose active background entities before the fault")
                time.sleep(0.10)
            operator.update(source_worker_incarnation=incumbent, source_real_entities_at_fault=counts["real_entities"],
                            source_active_entities_at_fault=counts["active_entities"], source_metrics_observed_monotonic_ns=observed)
        elif event == "permitted":
            require(evidence["source_state"]["incarnation"] == incumbent, "source incarnation changed after sampling its load")
            operator["bot_container_id"] = assert_live_bot(bridge)
            operator["bot_alive_at_fault"] = True
            operator["fault_requested_monotonic_ns"] = clock(bridge)["monotonic_ns"]
            require(0 <= operator["fault_requested_monotonic_ns"] - operator["source_metrics_observed_monotonic_ns"] <= 3 * NS,
                    "source load evidence became stale before fault execution")
        elif event == "killed":
            operator.update(source_exit_code=evidence["exit_code"], source_container_id=evidence["container_id"],
                            source_exit_observed_monotonic_ns=clock(bridge)["monotonic_ns"])
        elif event == "verified":
            require(assert_live_bot(bridge) == operator["bot_container_id"], "Bot container changed during recovery")
            operator["bot_alive_at_recovery"] = True
            operator["gateway_verified_monotonic_ns"] = clock(bridge)["monotonic_ns"]
    return observe


def collect_bot(bridge, output, mesh, workload):
    cid, _, _ = bridge.inspect("bot")
    code = int(run("docker", "wait", cid, timeout=workload.duration_ns / NS + 20))
    _, state, _ = bridge.inspect("bot")
    require(not state["Running"] and not state["OOMKilled"] and code == state["ExitCode"], "Bot exit is unconfirmed")
    for name in ("bot-report.json", "bot.log"):
        path = output / name
        path.write_bytes(scrub(path.read_bytes(), mesh))
    require(code in (0, 1), "Bot failed before producing a workload report")
    return code


def exercise(bridge, output, scratch, workload, hold_seconds, operator):
    subnet = bridge.create_network()
    operator["bridge"] = {"subnet": str(subnet), "id": bridge.network, "internal": True}
    mesh, roles = stage(ROOT, scratch, subnet, bridge.tag, load_world_size=4096)
    services = {item.name: item for item in roles}
    operator.update(world=mesh["world"], space=mesh["space"], source="west", successor="spare-west")
    evidence = mount("bind", output, "/evidence")
    audit = bridge.start_audit(subnet, scratch, extra_mounts=(evidence,), lifetime=600)
    bridge.start_roles((services[name] for name in STORES), scratch)
    stores = tuple(f"https://{services[name].alias}:2379" for name in STORES)
    operator["quorum_before"] = bridge.probe("quorum", "--stores", ",".join(stores))
    bridge.start_roles((role for role in roles if role.name not in STORES), scratch)
    operator["mesh_before"] = bridge.probe("mesh")
    operator["clock_before"] = clock(bridge)
    bot = start_bot(bridge, scratch, output, services, subnet, workload)
    expected = {role.name: (role.alias, role.address) for role in roles}
    operator["namespaces"] = bridge.namespaces({**expected, "audit": audit, "bot": bot})
    operator["bot_start_marker_unix_ns"] = wait_start(bridge, output / "bot-start")
    hold_until = time.monotonic() + hold_seconds
    try:
        operator["gateway_recovery"] = gateway_fault(bridge, services, mesh, stores, output,
            observe=observe_fault(bridge, services, mesh, output, operator, hold_until), arm_timeout=60)
    finally:
        operator["bot_exit_code"] = collect_bot(bridge, output, mesh, workload)
        operator["clock_after"] = clock(bridge)
    operator["quorum_after"] = bridge.probe("quorum", "--stores", ",".join(stores))
    require(operator["quorum_after"]["cluster_id"] == operator["quorum_before"]["cluster_id"],
            "Worker recovery crossed storage cluster identities")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd-bin-dir", type=Path, required=True, help="directory with pinned Linux etcd and etcdctl")
    parser.add_argument("--output", type=Path, required=True, help="new private evidence directory")
    parser.add_argument("--mode", choices=MODES, required=True)
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    os.umask(0o077)
    workload, hold_seconds = MODES[args.mode]
    operator = {"status": "failed", "scope": "local_distinct_docker_network_namespaces_loaded", "mode": args.mode,
                "requested": asdict(workload), "fault_hold_seconds": hold_seconds}
    try:
        docker_platform = platform()
        operator.update(platform=docker_platform, python_image=PYTHON, commit=run("git", "rev-parse", "HEAD"),
                        docker_version=run("docker", "version", "--format", "{{.Server.Version}}"),
                        go_version=run("go", "version"))
        with TemporaryDirectory(prefix="dwe-tls-load-", dir=output.parent) as temporary:
            scratch = Path(temporary)
            binary = build_bins(scratch, args.etcd_bin_dir.resolve(), docker_platform, extra_commands=("./cmd/bot",))
            operator["binary_sha256"] = digests(binary)
            bridge = Bridge("dwe-tls-load-" + uuid4().hex, docker_platform, binary)
            try:
                exercise(bridge, output, scratch, workload, hold_seconds, operator)
            finally:
                bridge.cleanup()
                operator["cleaned"] = True
        operator["status"] = "captured"
        save_json(output / "operator.json", operator)
        verification = verify_run(output)
        save_json(output / "loaded-verification.json", verification)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as err:
        operator["error"] = str(err)
        parser.exit(1, f"loaded native TLS recovery: {err}. Evidence: {output}\n")
    finally:
        save_json(output / "operator.json", operator)
    print(output / "loaded-verification.json")


if __name__ == "__main__":
    main()
