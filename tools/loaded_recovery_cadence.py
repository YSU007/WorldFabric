"""Measure the uninterrupted Workers against the complete offered time window."""

from worker_cadence import check_worker_tick_gate, summarize_worker_ticks


MIN_UNAFFECTED_TICK_HZ = 18


def summarize_unaffected_worker_cadence(raw_rows, raw_bot_report, operator):
    workers = tuple(operator["unaffected_workers"])
    source = operator["source"]
    original = {f"node-{index}" for index in range(raw_bot_report["world_nodes"])}
    if (source not in original or not workers or len(set(workers)) != len(workers)
            or set(workers) != original - {source} or operator["successor"] in workers):
        raise ValueError("expected every original active Worker except the fault target")
    selected = set(workers)
    measured = summarize_worker_ticks((row for row in raw_rows if row["worker"] in selected), raw_bot_report, workers)
    duration = measured["workload_ns"]
    conservative = {}
    for worker, stats in measured["workers"].items():
        if stats["status"] != "measured":
            conservative[worker] = stats
            continue
        report = {field: stats[field] for field in ("samples", "scrape_errors", "status", "covered_ns", "coverage",
                  "max_sample_gap_ns", "attempts", "failures", "successes")}
        report["sampled_success_hz"] = stats["success_hz"]
        # Count only successes between in-window scrapes, and use the full
        # offered duration as the denominator without extrapolating the gaps.
        report["success_hz"] = report["successes"] * 1_000_000_000 / duration
        conservative[worker] = report
    return {"workload_ns": duration, "workers": conservative,
            "gate": check_worker_tick_gate({"workers": conservative}, MIN_UNAFFECTED_TICK_HZ)}
