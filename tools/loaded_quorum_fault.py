"""Kill the observed leader in the disposable loaded-recovery fixture."""

import json
import secrets
import signal
import subprocess
import time

from container_host_loss import exact_receipt, verify_majority
from multihost_tls_probe import quorum_result, remaining, wait_for


def etcdctl(binary, endpoints, *command, timeout=4):
    argv = [str(binary), "--endpoints=" + ",".join(endpoints), "--write-out=json",
            "--dial-timeout=1s", "--command-timeout=2s", *command]
    result = subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
    if result.returncode or len(result.stdout) > 256 << 10:
        raise ValueError(f"etcdctl {' '.join(command[:2])} failed")
    return json.loads(result.stdout)


def observe(binary, endpoints, deadline):
    raw = {"health": etcdctl(binary, endpoints, "endpoint", "health", timeout=min(4, remaining(deadline))),
           "statuses": etcdctl(binary, endpoints, "endpoint", "status", timeout=min(4, remaining(deadline)))}
    return raw, quorum_result(endpoints, raw["statuses"], raw["health"], {})


def read_key(binary, quorum, key, value, revision):
    reads = {}
    for endpoint, member in quorum["member_ids"].items():
        raw = etcdctl(binary, (endpoint,), "get", "--consistency=l", key)
        exact_receipt(raw, key, value, revision, quorum["cluster_id"], member)
        reads[endpoint] = raw
    return reads


def write_key(binary, quorum, key):
    endpoint, value = quorum["leader_endpoint"], secrets.token_hex(16)
    put = etcdctl(binary, (endpoint,), "put", key, value)
    header = put["header"]
    if str(header["cluster_id"]) != quorum["cluster_id"] or str(header["member_id"]) != quorum["leader_id"]:
        raise ValueError("witness put did not use the observed leader in the original cluster")
    return {"key": key, "value": value, "put": put,
            "reads": read_key(binary, quorum, key, value, header["revision"])}


def stop_leader(binary, targets, bot, clock_pair):
    endpoints = tuple(target.endpoint for target in targets)
    if len(endpoints) != 3 or len(set(endpoints)) != 3 or any(target.process.poll() is not None for target in targets):
        raise ValueError("a leader fault needs three live fixture-owned voters")
    raw_before, before = wait_for("three-voter baseline", lambda deadline: observe(binary, endpoints, deadline))
    target, = (target for target in targets if target.endpoint == before["leader_endpoint"])
    prefix = f"/dwe-loaded-quorum/{secrets.token_hex(16)}"
    initial_write = write_key(binary, before, prefix + "/before")
    raw_before, rechecked = observe(binary, endpoints, time.monotonic() + 8)
    if rechecked != before or bot.poll() is not None or target.process.poll() is not None:
        raise ValueError("the original Leader or Bot changed before the storage fault")
    started = time.monotonic_ns()
    target.process.kill()
    exit_code = target.process.wait(timeout=3)
    completed = clock_pair()
    if exit_code != -signal.SIGKILL:
        raise ValueError("the selected original voter did not exit on SIGKILL")
    survivors = tuple(endpoint for endpoint in endpoints if endpoint != target.endpoint)
    raw_after, after = wait_for("original surviving etcd majority", lambda deadline: observe(binary, survivors, deadline),
                               duration=10)
    verify_majority(before, after, target.endpoint)
    revision = initial_write["put"]["header"]["revision"]
    retained = read_key(binary, after, initial_write["key"], initial_write["value"], revision)
    fresh = write_key(binary, after, prefix + "/after")
    if fresh["put"]["header"]["revision"] <= revision or bot.poll() is not None:
        raise ValueError("the majority did not establish a fresh write during the live load")
    return {"member": target.name, "endpoint": target.endpoint, "pid": target.process.pid, "exit_code": exit_code,
            "fault_started_monotonic_ns": started, "fault_completed_monotonic_ns": completed["monotonic_ns"],
            "fault_wall_unix_ns": completed["unix_ns"], "recovered_monotonic_ns": time.monotonic_ns(),
            "before": raw_before, "after": raw_after, "before_write": initial_write,
            "retained_reads": retained, "after_write": fresh}
