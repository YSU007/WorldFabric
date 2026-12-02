"""Collect and verify original Gateway receipts on the loaded fixture's two live voters."""

import json
from pathlib import Path
import re
import subprocess
import time

from gateway_recovery_acceptance import operation_id, positive_int
from multihost_tls_probe import quorum_result
from reconcile_checkpoint_receipts import invalid_constant, read_json, unique_object, validate_scope
from remote_acceptance import proxyless_env
from verify_gateway_recovery import decode, read_evidence


GATEWAY_MAJORITY_FILE = "gateway-majority-receipts.json"
INPUTS = ("walk", "hold", "resumed")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def receipt_keys(recovery, nonce):
    player = recovery["player"]
    require(positive_int(player) and isinstance(nonce, str) and re.fullmatch("[0-9a-f]{32}", nonce),
            "invalid armed Gateway player or nonce")
    return tuple((player, operation_id(player, f"{nonce}-{suffix}")) for suffix in INPUTS)


def leader_from_raw(fault, layout):
    original = {row["name"]: row["client"] for row in layout["configured_members"]}
    require(len(layout["configured_members"]) == len(original) == len(set(original.values())) == 3
            and original.get(fault["member"]) == fault["endpoint"],
            "Gateway majority collection requires the original loopback voting layout")
    urls = tuple(original.values())
    for url in urls:
        match = isinstance(url, str) and re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})", url)
        require(match and int(match[1]) <= 65535, "Gateway majority voter is outside the fixture loopback")
    survivors = tuple(url for url in urls if url != fault["endpoint"])
    before, after = (quorum_result(selected, fault[phase]["statuses"], fault[phase]["health"], {})
                     for phase, selected in (("before", urls), ("after", survivors)))
    require(before["leader_endpoint"] == fault["endpoint"] and before["cluster_id"] == after["cluster_id"],
            "Gateway majority raw Leader fault does not bind the original cluster")
    return {
        "original_cluster_id": before["cluster_id"],
        "original_voters": before["member_ids"],
        "surviving_voters": after["member_ids"],
        **{key: {"revision": fault[key]["put"]["header"]["revision"]} for key in ("before_write", "after_write")},
    }


def verify_reads(reads, recovery, keys, leader):
    original, survivors = leader["original_voters"], leader["surviving_voters"]
    require(len(original) == len(set(original.values())) == 3 and len(survivors) == 2 and
            all(original.get(endpoint) == member for endpoint, member in survivors.items()),
            "Gateway majority readers are outside the original voting membership")
    require(isinstance(reads, dict) and reads.keys() == survivors.keys(), "expected exact reads from both original survivors")
    before, replay = recovery["before"], recovery["after_replay"]
    old, acknowledged = before["receipts"], replay["receipts"]
    player = keys[0][0]
    require(before["entity"] == replay["entity"] == player and before["node"] == recovery["source"]
            and replay["node"] == recovery["successor"] and before["cell"] == replay["cell"]
            and positive_int(before["epoch"]) and replay["epoch"] == before["epoch"] + 1
            and len(old) == len(acknowledged) == len(keys) and old[:2] == acknowledged[:2]
            and old[2] == {"id": keys[2][1], "found": False},
            "Gateway recovery receipts do not bind the held actor and successor Epoch")
    for (_, id_), row, owner, epoch in zip(
            keys, acknowledged, (before["node"], before["node"], replay["node"]),
            (before["epoch"], before["epoch"], replay["epoch"]), strict=True):
        require(row["id"] == id_ and row["found"] is True and row["outcome"] == "applied"
                and row["owner"] == owner and row["epoch"] == epoch and positive_int(row["revision"]),
                "Gateway operation evidence does not bind an applied receipt for the held actor")
    walk, hold, resumed = (row["revision"] for row in acknowledged)
    before_write, after_write = (leader[key]["revision"] for key in ("before_write", "after_write"))
    cut = replay["record_revision"]
    require(all(positive_int(value) for value in (before_write, after_write, cut, before["record_revision"]))
            and walk < hold < before_write < after_write < resumed <= cut
            and hold <= before["record_revision"] < resumed,
            "Gateway and Leader writes are not ordered by original cluster revisions")

    matched = None
    for endpoint, identity in survivors.items():
        proof = reads[endpoint]
        valid = validate_scope(proof, "Gateway majority receipt read", cut)
        require(proof["world"] == recovery["world"] and proof["space"] == recovery["space"]
                and proof["cluster_id"] == leader["original_cluster_id"] and proof.get("member_id") == identity
                and tuple(valid) == keys,
                "Gateway majority read changed the scope, serving voter, cluster or exact receipt keys")
        require(all({key: value for key, value in observed.items() if key not in ("entity", "digest")} == expected
                    for observed, expected in zip(valid.values(), acknowledged, strict=True)),
                "Gateway majority read disagrees with recovered actor receipts")
        require(matched is None or valid == matched, "Gateway receipt digests differ between survivor reads")
        matched = valid
    return {"surviving_voters": survivors, "original_cluster_id": leader["original_cluster_id"],
            "snapshot_revisions": {endpoint: proof["snapshot_revision"] for endpoint, proof in reads.items()},
            "receipts": list(matched.values()), "retained_receipts": 2, "resumed_revision": resumed}


def collect_gateway_majority(directory, worldctl, *, scope=None):
    """Issue one exact linearizable read per original survivor inside the fixture."""
    root = Path(directory)
    artifacts = root / "recovery"
    recovery, armed = (decode(read_evidence(artifacts, name)) for name in ("recovery.json", "armed.json"))
    require(type(recovery["evidence_version"]) is int and recovery["evidence_version"] == 1
            and recovery["status"] == "passed"
            and all(armed[key] == recovery[key] for key in ("player", "source", "successor")),
            "Gateway recovery has not passed for the armed session")
    keys = receipt_keys(recovery, armed["nonce"])
    require(read_evidence(artifacts, "fault-applied") == armed["nonce"].encode("ascii") + b"\n",
            "Gateway fault marker does not match the armed session")
    leader = leader_from_raw(read_json(root / "leader-fault.json", "Leader fault"),
                             read_json(root / "etcd-layout.json", "etcd layout"))
    if scope is not None:
        require(all(scope[key] == recovery[key] for key in ("world", "space"))
                and ("player" not in scope or scope["player"] == recovery["player"]),
                "Gateway recovery does not match the requested fixture scope")
        if "store_endpoints" in scope:
            endpoints = scope["store_endpoints"]
            require(isinstance(endpoints, (list, tuple)) and len(endpoints) == 3
                    and set(endpoints) == leader["original_voters"].keys(),
                    "Gateway receipt layout does not match the fixture's three configured voters")
    selections = [argument for entity, id_ in keys for argument in ("-receipt", f"{entity}:{id_}")]
    reads = {}
    start = time.monotonic_ns()
    require(recovery["timeline"]["first_recovered_input_ns"] < start,
            "Gateway majority collection did not start after recovered input")
    for endpoint in leader["surviving_voters"]:
        command = [str(worldctl), "inspect-receipts", "-world", recovery["world"], "-space", recovery["space"],
                   "-store", endpoint, "-timeout", "5s", *selections]
        done = subprocess.run(command, env=proxyless_env(), capture_output=True, timeout=7)
        require(done.returncode == 0 and 0 < len(done.stdout) <= 64 << 10,
                "worldctl did not return a bounded Gateway receipt snapshot")
        reads[endpoint] = json.loads(done.stdout, object_pairs_hook=unique_object, parse_constant=invalid_constant)
    stop = time.monotonic_ns()
    verify_reads(reads, recovery, keys, leader)
    return {"sample_monotonic_ns": [start, stop], "reads": reads}


def verify_gateway_majority(evidence, recovery, nonce, leader, *, bot_exit_ns):
    """Bind exact receipt snapshots to the loaded Bot window and original voters."""
    require(isinstance(evidence, dict) and evidence.keys() == {"sample_monotonic_ns", "reads"},
            "invalid Gateway majority evidence object")
    window = evidence["sample_monotonic_ns"]
    require(isinstance(window, list) and len(window) == 2, "invalid Gateway majority read window")
    opened, closed = window
    recovered = recovery["timeline"]["first_recovered_input_ns"]
    require(all(positive_int(value) for value in (opened, closed, recovered, bot_exit_ns))
            and recovered < opened <= closed < bot_exit_ns,
            "Gateway majority reads fall outside recovered input and Bot exit")
    keys = receipt_keys(recovery, nonce)
    return {"sample_monotonic_ns": [opened, closed], **verify_reads(evidence["reads"], recovery, keys, leader)}
