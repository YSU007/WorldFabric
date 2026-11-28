#!/usr/bin/env python3
"""Verify an exact-source MMO 10k transaction-width pair and preserve gate failures."""

import argparse
from collections import defaultdict
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import file_digest
from itertools import pairwise
import json
from pathlib import Path
import re

import verify_wal_media as wal


WIDTHS = {"control": (96, 94), "wide": (192, 190)}
EXACT_FLAGS = {
    "--output": "/evidence/capacity", "--etcd-wal-root": "/bench-wal",
    "--scenarios": "mmo", "--workers": "8", "--etcd-members": "3",
    "--entities": "10000", "--observers": "1000", "--movers": "1000",
    "--duration": "120s", "--round-interval": "5s", "--max-bot-start-lag-ms": "250",
    "--durable-tick-parallelism": "8", "--world-size": "4096", "--chunk-size": "16",
    "--tick-hz": "20", "--tick-sample-ms": "250", "--min-worker-tick-hz": "18",
    "--seed": "42", "--timeout": "240", "--mmo-distribution": "cross-all",
    "--parallelism": "16", "--aoi-limit": "512", "--etcd-sample-ms": "2000",
    "--etcd-retention-seconds": "60", "--etcd-quota-backend-bytes": "6442450944",
    "--etcd-max-txn-ops": "256",
}
REQUIRED_SWITCHES = {
    "--batch-aoi", "--revisioned-work-index", "--fused-work-tick-read",
    "--revision-hinted-work-tick-read", "--durable-handoff-batch", "--durable-target-commit",
    "--etcd-leader-read-preference", "--durable-motion-ack-velocity",
}
WORKLOAD = {
    "scenario": "mmo", "backend": "mesh", "distribution": "cross-all", "simulation_mode": "hybrid",
    "bounds": {"Min": {"X": 0, "Y": 0}, "Max": {"X": 4096, "Y": 4096}},
    "chunk_size": 16, "cells": 8, "world_nodes": 8, "ingress_endpoints": 8, "entities_requested": 10_000,
    "entities_spawned": 10_000, "movers": 1_000, "observers": 1_000, "batch_aoi": True, "seed": 42,
    "parallelism": 16, "aoi_limit": 512, "tick_interval_ns": 50_000_000,
    "round_interval_ns": 5_000_000_000, "rounds_requested": 24, "duration_requested_ns": 120_000_000_000,
    "paced": True,
}
MOTION = {
    label: "dwe_world_motion_batch_" + label + "_total"
    for label in ("acknowledged", "rows_acknowledged", "splits", "unknown")
}
COUNTER_FAMILIES = {
    "work_tick_items": {
        label: f'dwe_world_work_tick_sample_items_total{{kind="{label}"}}'
        for label in ("marker_rows", "canonical_requests", "canonical_requested_keys", "canonical_values")
    },
    "work_tick_revision_hints": {
        label: f'dwe_world_work_tick_revision_hint_total{{kind="{label}"}}'
        for label in ("attempted_reads", "fallback_reads", "candidate_rows", "verified_rows")
    },
    "motion_ack_velocity": {
        label: f'dwe_world_motion_ack_velocity_total{{outcome="{label}"}}'
        for label in ("hit", "no_proof", "inapplicable", "compare_fallback", "unknown")
    },
}
ANCHORED_ONLY = {
    "fusion": {label: f'dwe_world_work_tick_fusion_total{{outcome="{label}"}}'
               for label in ("attempted", "used", "limited", "miss")},
    "topology": {label: f'dwe_world_work_tick_sample_topology_total{{source="{label}"}}'
                 for label in ("proof", "store")},
}
GAUGES = {
    "fused_read_operations": "dwe_world_fused_work_read_budget",
    "durable_motion_rows": "dwe_world_durable_motion_batch_size",
}
HISTOGRAMS = {
    "sample": ("durable_tick_stages", "sample", "dwe_world_durable_tick_stage_duration_seconds", 'stage="sample"'),
    "motion_batch": ("durable_tick_stages", "motion_batch", "dwe_world_durable_tick_stage_duration_seconds",
                     'stage="motion_batch"'),
    "fused_read": ("work_tick_sample", "fused_read", "dwe_world_work_tick_sample_stage_duration_seconds",
                   'stage="fused_read"'),
    "canonical_read": ("work_tick_sample", "canonical_read", "dwe_world_work_tick_sample_stage_duration_seconds",
                       'stage="canonical_read"'),
    "marker_range": ("work_tick_sample", "marker_range", "dwe_world_work_tick_sample_stage_duration_seconds",
                     'stage="marker_range"'),
    "tick_motion_wait": ("motion_lock_wait", "tick", "dwe_world_motion_lock_wait_seconds", 'path="tick"'),
}


def count(value):
    wal.require(type(value) is int and value >= 0, f"untyped or negative count: {value!r}")
    return value


def counter_delta(values, label):
    return wal.delta([count(v) for v in values], label)


def fixed_deltas(selected, before, after, group, metrics, worker):
    result = {}
    for label, metric in metrics.items():
        values = [before[metric], *(r[group][label] for r in selected), after[metric]]
        counter_delta(values, f"{worker} anchored {group}.{label}")
        result[label] = counter_delta(values[1:-1], f"{worker} window {group}.{label}")
    return result


def opening_snapshot(path):
    wanted = set(GAUGES.values()) | set(MOTION.values())
    wanted |= {metric for family in (*COUNTER_FAMILIES.values(), *ANCHORED_ONLY.values()) for metric in family.values()}
    wanted |= {f"{metric}_{suffix}{{{labels}}}" for _, _, metric, labels in HISTOGRAMS.values()
               for suffix in ("sum", "count")}
    found = {}
    for line in path.read_text().splitlines():
        tokens = line.split()
        if not tokens or tokens[0] not in wanted:
            continue
        key = tokens[0]
        wal.require(key not in found and len(tokens) == 2, f"{path} malformed or duplicated metric {key}")
        found[key] = wal.decimal(tokens[1]) if "_seconds_sum{" in key else wal.count(tokens[1])
    wal.require(set(found) == wanted, f"{path} missing raw metrics: {sorted(wanted - found.keys())}")
    return found


def duration_delta(selected, before, after, group, label, metric, tags, worker):
    count_key, sum_key = (f"{metric}_{kind}{{{tags}}}" for kind in ("count", "sum"))
    counts = [before[count_key], *(r[group][label]["count"] for r in selected), after[count_key]]
    counters = [before[sum_key], *(r[group][label]["sum_seconds"] for r in selected), after[sum_key]]
    moments = [wal.decimal(n) for n in counters]
    counter_delta(counts, f"{worker} anchored {label}")
    wal.require(all(b >= a for a, b in pairwise(moments)), f"{worker} histogram sum reset: {label}")
    events = counter_delta(counts[1:-1], f"{worker} window {label}")
    elapsed = moments[-2] - moments[1]
    exact = sum((Fraction(b) - Fraction(a) for a, b in pairwise(moments[1:-1])), Fraction())
    wal.require(Fraction(elapsed) == exact and (events or elapsed == 0),
                f"{worker} independent duration sum disagreed: {label}")
    return {"count": events, "sum_seconds": elapsed,
            "mean_ms": wal.checked_ratio(elapsed * 1000, events) if events else None}


def exact_flag(command, flag, expected):
    wal.require(command.count(flag) == 1 and command.index(flag) + 1 < len(command) and
                command[command.index(flag) + 1] == expected, f"unexpected command setting: {flag}")


def normalized_command(command, widths, root):
    for flag, value in EXACT_FLAGS.items():
        exact_flag(command, flag, value)
    for switch in REQUIRED_SWITCHES:
        wal.require(command.count(switch) == 1, f"missing or duplicated switch {switch}")
    command = command.copy()
    width_flags = ("--fused-work-read-budget", "--durable-motion-batch-size")
    for flag, value in zip(width_flags, widths, strict=True):
        exact_flag(command, flag, str(value))
        command[command.index(flag) + 1] = "<width>"
    values = set(EXACT_FLAGS) | set(width_flags)
    remaining = iter(command[command.index("--output"):])
    for option in remaining:
        if option in values:
            next(remaining)
        else:
            wal.require(option in REQUIRED_SWITCHES, f"unexpected experiment option {option}")
    bind = f"type=bind,src={root.resolve() / 'fixture'},dst=/fixture,readonly"
    exact_flag(command, "--entrypoint", "/bin/sh")
    wal.require(command.count(bind) == 1 and command[command.index(bind) - 1] == "--mount",
                "saved command does not mount its verified executable and tool fixture")
    command[command.index(bind)] = "<verified fixture>"
    return command


def fixed_supply(report, schedule):
    for key, expected in WORKLOAD.items():
        wal.require(type(report[key]) is type(expected) and report[key] == expected, f"unexpected workload field {key}")
    duration, interval = report["duration_requested_ns"], report["round_interval_ns"]
    planned = (duration + interval - 1) // interval
    wal.require(planned == len(range(0, duration, interval)) == report["rounds_requested"],
                "fixed round arithmetic disagreed")
    source = report["round_schedule"]
    wal.require(set(source) == {"started", "missed", "interrupted", "overran_slot"}, "unexpected round fields")
    started, missed, interrupted, overrun = (count(source[k]) for k in ("started", "missed", "interrupted", "overran_slot"))
    completed = count(report["rounds_completed"])
    wal.require(started + missed == planned and completed + interrupted == started and overrun <= started,
                "Bot round transitions disagree")
    for key in ("round_interval_ns", "duration_requested_ns", "rounds_requested", "rounds_completed"):
        wal.require(count(schedule[key]) == report[key], f"recorded Bot schedule mismatches {key}")
    for key, value in source.items():
        wal.require(count(schedule[key]) == value, f"recorded Bot schedule mismatches {key}")
    lag = count(report["cadence_lag_ns"]["max"])
    wal.require(count(schedule["max_allowed_start_lag_ms"]) == 250 and count(schedule["max_start_lag_ns"]) == lag,
                "recorded Bot start lag disagrees")
    load = report["workload"]
    operations = load["operations"]
    for name, operation in operations.items():
        attempts, errors = (count(operation[key]) for key in ("attempts", "errors"))
        quantiles = [count(operation["latency_ns"][key]) for key in ("p50", "p95", "p99", "p99_9", "max")]
        wal.require(errors <= attempts and quantiles == sorted(quantiles), f"operation counters or quantiles disagree: {name}")
    wal.require(all(sum(row[key] for row in operations.values()) == count(load[key]) for key in ("attempts", "errors")),
                "operation and workload totals disagree")
    offered = planned * report["movers"]
    emitted = operations["input"]["attempts"]
    wal.require(offered == sum(report["movers"] for _ in range(planned)) == count(schedule["expected_input_attempts"]) and
                count(schedule["input_attempts"]) == emitted and completed * report["movers"] <= emitted <= started * report["movers"],
                "applied input offer accounting disagreed")
    start, end = (count(report[f"workload_{position}_unix_ns"]) for position in ("started", "ended"))
    wal.require(0 < start < end and end - start == count(load["elapsed_ns"]), "Bot workload window is invalid")
    problems = []
    if end - start != duration:
        problems.append("workload window did not cover the requested duration")
    if missed or interrupted:
        problems.append(f"{missed} unstarted and {interrupted} interrupted of {planned} rounds")
    if overrun:
        problems.append(f"{overrun} of {started} rounds overran their assigned slots")
    if lag > 250_000_000:
        problems.append(f"maximum start lag {lag} ns exceeds 250 ms")
    if emitted != offered:
        problems.append(f"recorded {emitted} MMO inputs, expected {offered}")
    wal.require(schedule["failures"] == problems, "recorded and independently evaluated Bot schedule gate disagree")
    return {"schedule": schedule, "window_unix_ns": [start, end], "operations": operations,
            "workload_errors": load["errors"], "first_error": load.get("first_error"),
            "mmo_phase_latency_ns": report["mmo_phase_latency_ns"]}


def observed_motion_and_reads(data, workers, start, end, widths):
    grouped = defaultdict(list)
    for row in wal.rows(data / "worker-ticks.jsonl"):
        if wal.in_window(row, start, end):
            grouped[row["worker"]].append(row)
    result = {}
    for worker, cadence in workers.items():
        selected = grouped[worker]
        worker_id = worker.removeprefix("node-")
        before, after = (opening_snapshot(data / f"worker-{worker_id}-{mark}.prom") for mark in ("before", "after"))
        expected = dict(zip(GAUGES, widths, strict=True))
        for raw in (before, after):
            wal.require({label: raw[metric] for label, metric in GAUGES.items()} == expected,
                        f"{worker} live process gauges disagree with configured width")
        wal.require(all(r["transaction_budgets"] == expected for r in selected), f"{worker} sampled widths changed")
        counters = {family: fixed_deltas(selected, before, after, family, metrics, worker)
                    for family, metrics in {"motion_batches": MOTION, **COUNTER_FAMILIES}.items()}
        full = {family: {label: counter_delta([before[metric], after[metric]], f"{worker} anchored {label}")
                         for label, metric in metrics.items()} for family, metrics in ANCHORED_ONLY.items()}
        stages = {name: duration_delta(selected, before, after, *values, worker)
                  for name, values in HISTOGRAMS.items()}
        motion = counters["motion_batches"]
        acks, rows = (motion[k] for k in ("acknowledged", "rows_acknowledged"))
        wal.require(rows == cadence["motion_rows_acknowledged"], f"{worker} motion rows disagree with cadence")
        # All in-window series are monotonic. At the two edges an in-flight
        # scrape can see the increment of acknowledgements before publication
        # of its row count. Bound that race by one motion batch per edge.
        wal.require(max(acks - 1, 0) <= rows <= (acks + 1) * widths[1],
                    f"{worker} motion steps cannot fit acknowledged batches")
        wal.require(full["fusion"]["attempted"] >= stages["fused_read"]["count"],
                    f"{worker} fused attempts exceed the entire anchored window")
        hints = [count(row["etcd_leader_read_hint"]["active"]) for row in selected]
        wal.require(set(hints) <= {0, 1}, f"{worker} invalid active leader hint series")
        ticks = cadence["attempts"]
        result[worker] = {
            "tick_hz": cadence["success_hz"], "tick_failures": cadence["failures"], "tick_attempts": ticks,
            "scrapes": len(selected), "active_leader_hint_scrapes": hints.count(1), "covered_ns": cadence["covered_ns"],
            "motion": motion, "read_stats": {k: counters[k] for k in ("work_tick_items", "work_tick_revision_hints")},
            "stages": stages, "outer_window_proof_counters": full, "motion_ack_velocity": counters["motion_ack_velocity"],
            "acknowledged_motion_batches_per_100_rows": wal.checked_ratio(acks * 100, rows) if rows else None,
            "separate_canonical_requests_per_tick_attempt":
                wal.checked_ratio(counters["work_tick_items"]["canonical_requests"], ticks) if ticks else None,
            "fused_attempts_per_tick_attempt":
                wal.checked_ratio(stages["fused_read"]["count"], ticks) if ticks else None,
            "budgets": expected,
        }
    return result


def process_outcome(trial, actual, rate):
    exit_status = int((trial / "capacity.exit").read_text())
    lines = (trial / "capacity.log").read_text().splitlines()
    reported = [line for line in lines if line.startswith("mmo-8: ") and
                re.search(r"(bot exited with status|Bot schedule gate failed|Worker Tick gate failed)", line)]
    conflicts = actual["schedule"]["failures"]
    errors = actual["workload_errors"]
    if exit_status == 0:
        wal.require(not (errors or conflicts or rate["below_minimum"] or reported),
                    "capacity success disagrees with verified failures")
        category = "pass"
    else:
        wal.require(exit_status == 1 and len(reported) == 1, "capacity failed for an unverified process reason")
        line = reported[0]
        if line.startswith("mmo-8: bot exited with status 1"):
            wal.require(bool(errors or conflicts), "Bot exited without reported errors or incomplete fixed supply")
            category = "workload_process"
        elif line.startswith("mmo-8: Bot schedule gate failed"):
            wal.require(bool(conflicts) and not errors, "Bot schedule exit disagrees with reported workload and supply")
            category = "fixed_supply"
        elif line.startswith("mmo-8: Worker Tick gate failed"):
            wal.require(bool(rate["below_minimum"]) and not conflicts and not errors,
                        "Worker Tick exit disagrees with recomputed gates")
            category = "worker_rate"
        else:
            raise ValueError("capacity failed for an unverified reason")
    return {"exit": exit_status, "category": category, "reported": reported}


def fixture_code(root):
    hashes = {}
    fixture = root / "fixture"
    scripts = sorted(p for p in fixture.rglob("*.py") if p.is_file())
    for source in [fixture / "bin/go", *scripts]:
        with source.open("rb") as stream:
            hashes[str(source.relative_to(fixture))] = file_digest(stream, "sha256").hexdigest()
    wal.require({"tools/capacity.py", "tools/worker_cadence.py", "tools/workload_schedule.py", "mounts.py"} <= hashes.keys(),
                "staged workload and sampler tools are missing")
    return hashes


def arm(root, widths, source):
    root = root.resolve()
    build = wal.read(root / "build.json")
    wal.require(build["commit"] == source, "binary fixture source disagrees with explicit commit")
    binaries = wal.verify_build(root, build, False)
    trial = root / "A1"
    data = trial / "capacity/mmo-8"
    report = wal.read(data / "report.json")
    cadence = wal.read(data / "worker-cadence.json")
    wal.require(report["git_commit"] == source and report["git_modified"] is False and report["os"] == "linux" and
                report["setup"]["errors"] == 0 and report["etcd_leader_read_preference"] is True and
                report["durable_motion_ack_velocity"] is True and
                (report["fused_work_read_budget"], report["durable_motion_batch_size"]) == widths,
                "setup, provenance, or recorded width does not match the arm")
    actual = fixed_supply(report, wal.read(data / "bot-schedule.json"))
    start, end = actual["window_unix_ns"]
    wal.require(cadence["sample_interval_ms"] == 250 and cadence["workload_ns"] == end - start and
                (cadence["workload_started_unix_ns"], cadence["workload_ended_unix_ns"]) == (start, end),
                "Bot and Worker cadence periods disagree")
    stats = wal.worker_samples(data, start, end, cadence, 8)
    thresholds = cadence["gate"]
    wal.require(thresholds["min_success_hz"] == 18 and thresholds["min_coverage"] == Decimal("0.8"),
                "Worker Tick threshold or required coverage changed")
    symbolic = int(any(v["success_hz"] < 18 for v in stats.values()))
    rate = wal.check_gate(stats, thresholds, symbolic)
    outcome = process_outcome(trial, actual, rate)
    layout = wal.read(data / "etcd-layout.json")
    wal.require(layout["max_txn_ops"] == 256 and layout["auto_compaction"] == {"mode": "periodic", "retention_seconds": 60},
                "disposable etcd quorum configuration changed")
    membership = wal.check_cluster(data, layout, False)
    for name in sorted(membership["members"]):
        logs = (data / f"etcd-{name}.log").read_text().splitlines()
        launches = [entry["args"] for line in logs if line.startswith("{")
                    and (entry := json.loads(line)).get("msg") == "Running: "]
        wal.require(len(launches) == 1, f"{name} missing unambiguous native startup argv")
        exact_flag(launches[0], "--max-txn-ops", "256")
        exact_flag(launches[0], "--quota-backend-bytes", "6442450944")
        exact_flag(launches[0], "--auto-compaction-mode", "periodic")
        exact_flag(launches[0], "--auto-compaction-retention", "60s")
    mounts, command = wal.check_mounts(trial, "A1", layout, membership, build)
    command = normalized_command(command, widths, root)
    storage = wal.storage_samples(data, start, end)
    voters = [(m["etcd_version"], m["etcd_git_sha"]) for m in membership["members"].values()]
    wal.require(len(set(voters)) == 1, "etcd voters ran different builds")
    return {
        "build": build, "verified_binaries": binaries, "fixture_tools_sha256": fixture_code(root), "command": command,
        "storage": storage, "mounts": {key: mounts[key] for key in ("wal_fs", "backend_fs", "backend_mount", "wal_mount",
                                                                   "kernel", "machine", "python_version", "gomaxprocs")},
        "etcd_build": voters[0], "etcd_max_txn_ops": layout["max_txn_ops"], "cluster": membership["cluster_id"],
        "runtime": {key: report[key] for key in ("go_version", "os", "architecture", "logical_cpus", "gomaxprocs")},
        "workload": WORKLOAD, "actual": actual, "worker_cadence_threshold": rate, "process_outcome": outcome,
        "slowest_hz": min(v["success_hz"] for v in stats.values()),
        "workers": observed_motion_and_reads(data, stats, start, end, widths),
    }


def totals(arm_result):
    workers = list(arm_result["workers"].values())
    acks, rows = (sum(w["motion"][key] for w in workers) for key in ("acknowledged", "rows_acknowledged"))
    samples = sum(w["tick_attempts"] for w in workers)
    fusion = sum(w["stages"]["fused_read"]["count"] for w in workers)
    reads = sum(w["read_stats"]["work_tick_items"]["canonical_requests"] for w in workers)
    wal.require(acks > 0 and rows > 0 and samples > 0, "no motion or tick attribution activity")
    return {
        "tick_attempts": samples, "fused_read_attempts": fusion, "separate_canonical_requests": reads,
        "acknowledged_batches": acks, "acknowledged_rows": rows,
        "acknowledged_batches_per_100_rows": wal.checked_ratio(acks * 100, rows),
        "fused_attempts_per_tick_attempt": wal.checked_ratio(fusion, samples),
        "separate_canonical_requests_per_tick_attempt": wal.checked_ratio(reads, samples),
        "unknown_motion_batches": sum(w["motion"]["unknown"] for w in workers),
        "split_motion_batches": sum(w["motion"]["splits"] for w in workers),
    }


def verify_pair(control, wide):
    for key in ("build", "fixture_tools_sha256", "command", "runtime", "mounts", "etcd_build", "etcd_max_txn_ops", "workload"):
        wal.require(control[key] == wide[key], f"pair differs beyond explicit width treatment: {key}")
    for key in ("host", "process_limits"):
        wal.require(control["storage"][key] == wide["storage"][key], f"pair changed resource environment: {key}")
    wal.require(control["cluster"] != wide["cluster"] and
                control["actual"]["window_unix_ns"][1] <= wide["actual"]["window_unix_ns"][0],
                "paired runs reused a cluster or overlapped")
    a, b = (totals(run) for run in (control, wide))
    return {
        "motion_batches_per_100_rows_delta": b["acknowledged_batches_per_100_rows"] - a["acknowledged_batches_per_100_rows"],
        "fused_attempts_per_tick_attempt_delta": b["fused_attempts_per_tick_attempt"] - a["fused_attempts_per_tick_attempt"],
        "separate_canonical_requests_per_tick_attempt_delta":
            b["separate_canonical_requests_per_tick_attempt"] - a["separate_canonical_requests_per_tick_attempt"],
        "slowest_tick_hz_delta": wide["slowest_hz"] - control["slowest_hz"],
        "control_totals": a, "wide_totals": b,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("control", type=Path)
    parser.add_argument("wide", type=Path)
    parser.add_argument("output", type=Path, help="new JSON file")
    parser.add_argument("--source-sha", default="18892d0156b5921e6fe2f2b981cccd41f048b83e",
                        help="the complete candidate Git commit used in both arms")
    args = parser.parse_args()
    wal.require(re.fullmatch(r"[0-9a-f]{40}", args.source_sha) is not None, "expected full source commit SHA")
    with localcontext() as decimal_context:
        decimal_context.prec = 48
        control, wide = (arm(root, WIDTHS[label], args.source_sha)
                         for label, root in (("control", args.control), ("wide", args.wide)))
        analysis = verify_pair(control, wide)
        result = {"schema": "dwe-mmo-observed-transaction-width-v1",
                  "control": control, "wide": wide, "analysis": analysis}
        with args.output.open("x") as stream:
            json.dump(result, stream, sort_keys=True, default=str, separators=(",", ":"))
            stream.write("\n")
        for label, case in (("control", control), ("wide", wide)):
            schedule = case["actual"]["schedule"]
            print(label, "slowest Hz", f"{case['slowest_hz']:.6f}", "exit", case["process_outcome"]["exit"],
                  "stage", case["process_outcome"]["category"], "input attempts", schedule["input_attempts"],
                  "round overruns", schedule["overran_slot"])
        print("Verified paired raw evidence", args.output)


if __name__ == "__main__":
    main()
