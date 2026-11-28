#!/usr/bin/env python3
"""Verify native TLS Worker recovery inside the recorded Linux Bot window."""

import argparse
import hashlib
from ipaddress import ip_address
import json
import os
from pathlib import Path
import re
import stat

from multihost_tls_probe import STORES, origin
from remote_acceptance import verify_metrics_identity
from verify_gateway_recovery import read_evidence, verify_run as verify_gateway
from verify_loaded_recovery import CLOCK_TOLERANCE_NS, clock_offset, nonnegative, positive, require
from workload_schedule import summarize_bot_schedule


SCOPE = "local_distinct_docker_network_namespaces_loaded"
SOURCE = "west"
SUCCESSOR = "spare-west"
HEX_SHA = re.compile(r"[0-9a-f]{40}")
HEX_DIGEST = re.compile(r"[0-9a-f]{64}")


def read_bounded(path, limit):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as handle:
        require(stat.S_ISREG(os.fstat(handle.fileno()).st_mode), f"{path.name} must be a regular file")
        raw = handle.read(limit + 1)
    require(len(raw) <= limit, f"{path.name} exceeds its evidence limit")
    return raw, hashlib.sha256(raw).hexdigest()


def read_report(path, limit):
    raw, digest = read_bounded(path, limit)
    report = json.loads(raw)
    require(isinstance(report, dict), f"{path.name} must contain a JSON object")
    return report, digest


def verify_operator(operator):
    require(operator["status"] == "captured" and operator["scope"] == SCOPE
            and operator["source"] == SOURCE and operator["successor"] == SUCCESSOR
            and all(isinstance(operator[name], str) and operator[name] for name in ("world", "space")),
            "fixture operator did not capture the expected World, Worker roles, and scope")
    require(type(operator["source_exit_code"]) is int and operator["source_exit_code"] == 137
            and operator["bot_alive_at_fault"] is True and operator["bot_alive_at_recovery"] is True,
            "no recorded hard kill and concurrent Bot process")
    require(type(operator["bot_exit_code"]) is int and operator["bot_exit_code"] in (0, 1),
            "unexpected Bot exit status")
    hashes = operator["binary_sha256"]
    require(isinstance(operator["commit"], str) and HEX_SHA.fullmatch(operator["commit"])
            and isinstance(hashes, dict) and "bot" in hashes
            and all(isinstance(digest, str) and HEX_DIGEST.fullmatch(digest) for digest in hashes.values()),
            "incomplete compiled Bot identity")


def verify_workload(bot, operator):
    requested = operator["requested"]
    require(bot["os"] == "linux" and bot["scenario"] == "mmo" and bot["backend"] == "mesh" and bot["paced"] is True
            and bot["git_modified"] is False and bot["git_commit"] == operator["commit"]
            and positive(bot["world_nodes"]) and bot["world_nodes"] == 2
            and positive(bot["ingress_endpoints"]) and bot["ingress_endpoints"] == 2,
            "Bot is not the expected built Linux MMO mesh on two active ingress routes")
    require(requested["distribution"] == bot["distribution"] == "cross-all"
            and 1 <= requested["parallelism"] <= 256,
            "fixture request must specify cross-all and bounded Bot dispatch")
    balanced = requested.get("balanced_crossing", False)
    require(type(balanced) is bool and bot.get("balanced_crossing", False) is balanced,
            "Bot report does not match the requested crossing directions")
    for name, key in (("entities", "entities_requested"), ("movers", "movers"), ("observers", "observers"),
                      ("duration_ns", "duration_requested_ns"), ("round_interval_ns", "round_interval_ns"),
                      ("parallelism", "parallelism")):
        require(positive(requested[name]) and positive(bot[key]) and requested[name] == bot[key],
                f"Bot report does not match the requested {name}")
    entities, movers, observers = (requested[key] for key in ("entities", "movers", "observers"))
    require(movers <= entities and observers <= entities and type(bot["entities_spawned"]) is int
            and bot["entities_spawned"] == entities and nonnegative(bot["setup"]["errors"]) and bot["setup"]["errors"] == 0,
            "Bot did not seed the requested population")

    start, end = (bot[f"workload_{side}_unix_ns"] for side in ("started", "ended"))
    workload = bot["workload"]
    require(positive(start) and positive(end) and start < end <= start + requested["duration_ns"]
            and start == operator["bot_start_marker_unix_ns"]
            and positive(workload["elapsed_ns"]) and workload["elapsed_ns"] == end - start,
            "actual Bot wall window disagrees with its independent start marker or elapsed duration")
    schedule = summarize_bot_schedule(bot, None, None)
    total, started, completed, missed, interrupted, overran = (schedule[name] for name in (
        "rounds_requested", "started", "rounds_completed", "missed", "interrupted", "overran_slot"))
    interval, duration = requested["round_interval_ns"], requested["duration_ns"]
    require(all(nonnegative(value) for value in (total, started, completed, missed, interrupted, overran))
            and (total - 1) * interval < duration <= total * interval
            and started + missed == total and completed + interrupted == started and interrupted <= 1 and overran <= started
            and completed > 0 and nonnegative(schedule["max_start_lag_ns"]),
            "Bot round schedule is missing, inconsistent or lacks a completed round")

    ops = {name: {key: count[key] for key in ("attempts", "errors")}
           for name, count in workload["operations"].items()}
    require(all(nonnegative(count["attempts"]) and nonnegative(count["errors"])
                and count["errors"] <= count["attempts"] for count in ops.values())
            and all(nonnegative(workload[key]) and workload[key] == sum(count[key] for count in ops.values())
                    for key in ("attempts", "errors")),
            "Bot operation counters are inconsistent")
    inputs, views = ops["input"], ops["observe"]
    require(inputs["errors"] < inputs["attempts"] <= started * movers
            and 0 < views["attempts"] <= started * observers
            and (workload["errors"] == 0 or operator["bot_exit_code"] == 1),
            "Bot lacks successful inputs or has invalid operation bounds or exit status")
    return {
        "window_unix_ns": [start, end], "requested": dict(requested),
        "round_schedule": schedule, "operations": ops, "application_errors": workload["errors"],
        "application_error_scope": "entire_workload_window", "bot_exit_code": operator["bot_exit_code"],
    }


def gateway_evidence(root, operator):
    verified = verify_gateway(root, world=operator["world"], space=operator["space"])
    raw = read_evidence(root, "recovery.json")
    require(hashlib.sha256(raw).hexdigest() == verified["sha256"]["recovery.json"],
            "Gateway timeline changed after receipt and session verification")
    capture = json.loads(raw)
    require(verified["status"] == "verified" and verified["mode"] == "operator_observed_endpoint_fault"
            and verified["source"]["node"] == SOURCE and verified["successor"]["node"] == SUCCESSOR
            and verified["cell"] == "west" and capture["endpoints"] == {
                "source": origin(SOURCE), "successor": origin(SUCCESSOR), "gateway": origin("gateway")},
            "Gateway evidence does not name the expected native HTTPS roles")
    return verified, capture["timeline"]


def verify_overlap(operator, timeline, workload):
    first, last = operator["clock_before"], operator["clock_after"]
    offsets = [clock_offset(pair) for pair in (first, last)]
    require(max(offsets) - min(offsets) <= CLOCK_TOLERANCE_NS, "wall and monotonic clock offset changed during recovery")
    events = {
        "permit": timeline["fault_permit_ns"],
        "kill_requested": operator["fault_requested_monotonic_ns"],
        "source_exit_observed": operator["source_exit_observed_monotonic_ns"],
        "gateway_observed_kill": timeline["operator_applied_observed_ns"],
        "source_unavailable": timeline["source_unavailable_ns"],
        "first_recovered_input": timeline["first_recovered_input_ns"],
        "first_recovered_view": timeline["first_recovered_view_ns"],
        "gateway_verified": operator["gateway_verified_monotonic_ns"],
    }
    require(all(positive(value) for value in events.values()), "missing monotonic recovery events")
    recovered = (events["first_recovered_input"], events["first_recovered_view"])
    require(first["monotonic_ns"] <= events["permit"] <= events["kill_requested"] <= events["source_exit_observed"]
            <= events["gateway_observed_kill"] <= events["source_unavailable"] <= min(recovered)
            <= max(recovered) <= events["gateway_verified"] <= last["monotonic_ns"],
            "hard kill and client recovery events are out of Linux kernel clock order")
    low = min(offsets) - CLOCK_TOLERANCE_NS
    high = max(offsets) + CLOCK_TOLERANCE_NS
    bounds = {key: [value + low, value + high] for key, value in events.items()}
    start, end = workload["window_unix_ns"]
    require(first["unix_ns"] <= start < end <= last["unix_ns"]
            and all(start < lower <= upper < end for key, (lower, upper) in bounds.items() if key != "gateway_verified"),
            "hard kill or first recovered Gateway input and view is outside the Bot window")
    return {"clock_before": dict(first), "clock_after": dict(last),
            "clock_offset_samples_ns": offsets, "clock_tolerance_ns": CLOCK_TOLERANCE_NS,
            "events_monotonic_ns": events, "event_bounds_unix_ns": bounds}


def input_lower_bounds(workload, overlap):
    schedule = workload["round_schedule"]
    start = workload["window_unix_ns"][0]
    interval = workload["requested"]["round_interval_ns"]
    movers = workload["requested"]["movers"]
    started = schedule["started"]
    inputs = workload["operations"]["input"]
    successful = inputs["attempts"] - inputs["errors"]
    bounds = overlap["event_bounds_unix_ns"]
    earliest_kill = bounds["kill_requested"][0]
    latest_recovery = max(bounds[key][1] for key in ("first_recovered_input", "first_recovered_view"))
    # runRounds starts a prefix of the offered slots sequentially. Each round can
    # record at most one input per mover. An overrun can invalidate one timely
    # slot, and no round can issue an input before its planned start.
    nominally_finished = min(started, max(0, (earliest_kill - start - 1) // interval))
    possibly_not_finished = min(started, started - nominally_finished + schedule["overran_slot"])
    possibly_started_early = min(started, max(0, (latest_recovery - start) // interval + 1))
    before = max(0, successful - movers * possibly_not_finished)
    after = max(0, successful - movers * possibly_started_early)
    require(before + after <= successful, "disjoint Bot input lower bounds exceed the full-window successes")
    return {"method": "aggregate_successes_minus_complementary_slot_capacity",
            "successes_before_kill_request_at_least": before, "successes_after_gateway_recovery_at_least": after,
            "before_kill_request_proven": before > 0, "after_gateway_recovery_proven": after > 0}


def source_load(output, operator, verified, overlap, workload):
    keys = ("source_real_entities_at_fault", "source_active_entities_at_fault", "source_worker_incarnation")
    observed_key = "source_metrics_observed_monotonic_ns"
    if not any(key in operator for key in (*keys, observed_key)):
        return {"status": "unreported"}
    real, active, boot = (operator[key] for key in keys)
    require(positive(real) and positive(active) and active <= real and boot == verified["source"]["incarnation"],
            "pre-fault source metrics do not show active entities on the armed incarnation")
    raw, digest = read_bounded(output / "source-at-permit.prom", 2 << 20)
    text = raw.decode("utf-8")
    verify_metrics_identity(text, {"world": operator["world"], "space": operator["space"],
                                   "node": SOURCE, "cell": verified["cell"], "incarnation": boot}, required=True)
    for metric, value in (("dwe_world_real_entities", real), ("dwe_world_active_entities", active)):
        values = [line for line in text.splitlines() if line.startswith(metric + " ")]
        require(values == [f"{metric} {value}"], "raw source gauge disagrees with operator load evidence")
    proof = {"status": "verified", "real_entities": real, "active_entities": active,
             "source_worker_incarnation": boot, "sha256": digest}
    if observed_key in operator:
        sample = operator[observed_key]
        events = overlap["events_monotonic_ns"]
        require(positive(sample) and overlap["clock_before"]["monotonic_ns"] <= sample <= events["permit"]
                and events["kill_requested"] - sample <= 3_000_000_000,
                "source metrics were not observed within three seconds before the permitted kill request")
        offsets = overlap["clock_offset_samples_ns"]
        bounds = [sample + min(offsets) - CLOCK_TOLERANCE_NS, sample + max(offsets) + CLOCK_TOLERANCE_NS]
        start, end = workload["window_unix_ns"]
        require(start < bounds[0] <= bounds[1] < end, "source metric was observed outside the Bot window")
        proof.update(observed_monotonic_ns=sample, observed_bounds_unix_ns=bounds,
                     age_at_kill_request_ns=events["kill_requested"] - sample)
    return proof


def namespaces(operator):
    keys = ("namespaces", "bot_container_id", "source_container_id")
    if not any(key in operator for key in keys):
        return None
    rows = operator["namespaces"]
    expected = {"bot", "audit", SOURCE, "east", SUCCESSOR, "gateway", "etcd-a", "etcd-b", "etcd-c"}
    require(isinstance(rows, dict) and rows.keys() == expected, "incomplete fixture namespace evidence")
    for name, row in rows.items():
        address = ip_address(row["address"])
        require(address.version == 4 and address.is_private and not address.is_loopback
                and positive(row["pid"]) and HEX_DIGEST.fullmatch(row["container_id"])
                and HEX_DIGEST.fullmatch(row["sandbox_id"]) and re.fullmatch(r"net:\[\d+\]", row["network_namespace"]),
                "fixture namespace lacks an isolated container, address or inode")
        if name not in ("bot", "audit"):
            require(row["alias"] == f"{name}.dwe.example", "native TLS role does not match its fixture alias")
    for key in ("container_id", "pid", "address", "sandbox_id", "network_namespace"):
        require(len({row[key] for row in rows.values()}) == len(rows), f"fixture roles share {key}")
    require(rows["bot"]["container_id"] == operator["bot_container_id"]
            and rows[SOURCE]["container_id"] == operator["source_container_id"],
            "hard kill or Bot evidence addresses a different container")
    return rows


def quorum_continuity(operator, network):
    if not any(key in operator for key in ("quorum_before", "quorum_after")):
        return None
    first, last = (operator[key] for key in ("quorum_before", "quorum_after"))
    for row in (first, last):
        members = row["member_ids"]
        require(isinstance(members, dict) and members.keys() == set(STORES) and len(set(members.values())) == len(STORES)
                and all(isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,19}", value) and int(value) < 1 << 64
                        for value in [row["cluster_id"], *members.values()])
                and len(row["endpoints"]) == len(STORES) and set(row["endpoints"]) == set(STORES)
                and len(row["linearizable_health"]) == len(STORES) and set(row["linearizable_health"]) == set(STORES)
                and row["leader_endpoint"] in members and members[row["leader_endpoint"]] == row["leader_id"],
                "quorum evidence does not show all three live native TLS voters")
        if network is not None:
            expected = {endpoint: network[f"etcd-{letter}"]["address"] for endpoint, letter in zip(STORES, "abc", strict=True)}
            require(row["resolved"] == expected, "quorum endpoints differ from fixture namespace addresses")
    require(first["cluster_id"] == last["cluster_id"] and first["member_ids"] == last["member_ids"],
            "etcd voter identities changed during the Worker fault")
    return {"cluster_id": first["cluster_id"], "member_ids": first["member_ids"],
            "leader_before": first["leader_id"], "leader_after": last["leader_id"]}


def verify_run(output: Path) -> dict:
    operator, operator_digest = read_report(output / "operator.json", 64 << 10)
    bot, bot_digest = read_report(output / "bot-report.json", 8 << 20)
    verify_operator(operator)
    workload = verify_workload(bot, operator)
    verified, timeline = gateway_evidence(output / "gateway-fault", operator)
    overlap = verify_overlap(operator, timeline, workload)
    observed_load = source_load(output, operator, verified, overlap, workload)
    network = namespaces(operator)
    quorum = quorum_continuity(operator, network)
    return {
        "status": "verified", "scope": SCOPE, "world": operator["world"], "space": operator["space"],
        "source": SOURCE, "successor": SUCCESSOR, "source_exit_code": operator["source_exit_code"],
        "operator_observed_bot_process_overlap": True, "workload": workload, "overlap": overlap,
        "input_lower_bounds": input_lower_bounds(workload, overlap), "source_load": observed_load,
        "namespaces": network, "quorum_continuity": quorum,
        "gateway_recovery": verified, "commit": operator["commit"],
        "operator_recorded_binary_sha256": operator["binary_sha256"],
        "sha256": {"operator.json": operator_digest, "bot-report.json": bot_digest},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    args = parser.parse_args()
    try:
        result = verify_run(args.run_dir)
    except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError) as error:
        parser.exit(1, f"loaded TLS recovery evidence: {error}\n")
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
