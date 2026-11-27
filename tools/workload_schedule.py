"""Shared accounting for explicitly paced Bot workload rounds."""

import re


def summarize_bot_schedule(report, samples, max_start_lag_ms):
    schedule = report.get("round_schedule")
    lag = report.get("cadence_lag_ns")
    schedule = schedule if isinstance(schedule, dict) else {}
    lag = lag if isinstance(lag, dict) else {}
    workload = report.get("workload")
    workload = workload if isinstance(workload, dict) else {}
    result = {
        "round_interval_ns": report.get("round_interval_ns"),
        "duration_requested_ns": report.get("duration_requested_ns", 0),
        "rounds_requested": report.get("rounds_requested"),
        "rounds_completed": report.get("rounds_completed"),
        **{name: schedule.get(name) for name in ("started", "missed", "interrupted", "overran_slot")},
        "max_start_lag_ns": lag.get("max"),
        "max_allowed_start_lag_ms": max_start_lag_ms,
        "failures": [],
    }
    failures = result["failures"]
    interval, duration = result["round_interval_ns"], result["duration_requested_ns"]
    requested, started, completed, missed, interrupted, overran = (
        result[name] for name in ("rounds_requested", "started", "rounds_completed", "missed", "interrupted", "overran_slot")
    )
    if type(interval) is not int or interval <= 0 or type(duration) is not int or duration < 0:
        failures.append("invalid or missing round interval or duration")
    elif samples is None:
        expected = (duration + interval - 1) // interval
        if duration <= 0 or requested != expected:
            failures.append(f"requested {requested} rounds, expected {expected} in the duration")
        window = workload.get("elapsed_ns")
        begin, end = (report.get(f"workload_{side}_unix_ns") for side in ("started", "ended"))
        if (type(begin) is not int or type(end) is not int or begin <= 0
                or end - begin != duration or window != duration):
            failures.append("workload window did not cover the requested duration")
    elif requested != samples or duration != 0:
        failures.append(f"requested {requested} rounds, expected {samples} samples")

    counters = (requested, started, completed, missed, interrupted, overran)
    if (not all(type(value) is int and value >= 0 for value in counters) or requested == 0
            or started + missed != requested or completed + interrupted != started or overran > started):
        failures.append("inconsistent round counters")
    else:
        if missed or interrupted:
            failures.append(f"{missed} unstarted and {interrupted} interrupted of {requested} rounds")
        if overran:
            failures.append(f"{overran} of {started} rounds overran their assigned slots")
    maximum = result["max_start_lag_ns"]
    if type(maximum) is not int or maximum < 0:
        failures.append("missing or invalid start lag")
    elif max_start_lag_ms is not None and maximum > max_start_lag_ms * 1_000_000:
        failures.append(f"maximum start lag {maximum} ns exceeds {max_start_lag_ms} ms")

    if report.get("scenario") == "mmo":
        movers = report.get("movers")
        if type(movers) is not int or movers < 0 or type(requested) is not int or requested <= 0:
            failures.append("invalid mover or requested round count for MMO input accounting")
        else:
            expected = movers * requested
            operations = workload.get("operations")
            input_ops = operations.get("input", {}) if isinstance(operations, dict) else None
            attempts = input_ops.get("attempts", 0) if isinstance(input_ops, dict) else None
            result["expected_input_attempts"] = expected
            result["input_attempts"] = attempts
            if type(attempts) is not int or attempts != expected:
                failures.append(f"recorded {attempts} MMO inputs, expected {expected}")
    return result


_DURATION_PART = re.compile(r"(?:([0-9]+)(?:\.([0-9]*))?|\.([0-9]+))(ns|us|µs|μs|ms|s|m|h)")
_UNIT_NS = {"ns": 1, "us": 1000, "µs": 1000, "μs": 1000, "ms": 10**6,
            "s": 10**9, "m": 60 * 10**9, "h": 3600 * 10**9}


def go_duration_ns(value):
    """Normalize positive Go-duration syntax into exact integer nanoseconds.

    Forward the normalized integer to Bot so decimal fractions are never
    compared against a separate floating-point conversion.
    """
    offset = 1 if value.startswith("+") else 0
    total = 0
    while offset < len(value):
        part = _DURATION_PART.match(value, offset)
        if part is None:
            raise ValueError("expected a positive Go duration")
        whole, fractional, bare_fraction, unit = part.groups()
        amount = _UNIT_NS[unit]
        total += int(whole or "0") * amount
        fraction = fractional or bare_fraction
        if fraction:
            total += int(fraction) * amount // 10**len(fraction)
        offset = part.end()
    if not 0 < total <= (1 << 63) - 1:
        raise ValueError("expected a positive Go duration within int64 nanoseconds")
    return total
