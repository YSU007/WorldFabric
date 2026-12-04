#!/usr/bin/env python3
"""Check the coverage and release evidence of a Studio stability run."""
import argparse
import json
from pathlib import Path
from statistics import median
import sys


def integer(row, key):
    value = row.get(key)
    if type(value) is not int or value < 0:
        raise ValueError(f"invalid {key}: {value!r}")
    return value


def increases(values):
    return values[0] > 0 and all(current > previous for previous, current in zip(values, values[1:]))


def medians(rows, duration_ms, keys):
    windows = ((1, 2), (3, 4), (5, 6))
    results = []
    for start, end in windows:
        lower = duration_ms * start // 6
        upper = duration_ms * end // 6
        samples = [row for row in rows if lower <= row["elapsedMs"] < upper]
        values = {key: median(row[key] for row in samples) for key in keys if samples}
        results.append({"fromMs": lower, "beforeMs": upper, "samples": len(samples), "medians": values})
    return results


def review(report, mode, seconds):
    rows = report.get("samples")
    if (report.get("schemaVersion" if mode == "browser" else "version") != "v1"
            or not isinstance(rows, list) or len(rows) < 2 or any(not isinstance(row, dict) for row in rows)):
        raise ValueError("report requires a v1 schema and at least two resource samples")

    elapsed = [integer(row, "elapsedMs") for row in rows]
    if any(next_at <= previous for previous, next_at in zip(elapsed, elapsed[1:])):
        raise ValueError("release checkpoints are out of time order")
    duration_ms = seconds * 1000
    if mode == "browser" and integer(report, "requestedSeconds") != seconds:
        raise ValueError("browser report is for a different requested duration")
    # The Go runner may finish after the last complete sampling window has
    # less than one second left. Browser sampling must cover the full run.
    tolerance_ms = 0 if mode == "browser" else 1000
    problems = []
    if elapsed[-1] + tolerance_ms < duration_ms:
        problems.append("release evidence ends before the requested duration")

    if mode == "browser":
        if integer(report, "elapsedMs") < elapsed[-1]:
            problems.append("the last browser checkpoint is outside the reported run")
        keys = ("heapUsedBytes", "nodes", "jsEventListeners")
        if any(integer(row, "documents") != 1 or integer(row, "openWebSockets") or integer(row, "canvases") for row in rows):
            problems.append("a browser checkpoint retained a WebSocket, a map canvas or another document")
        if any(not 1 <= integer(row, "recordFrames") <= 240 for row in rows):
            problems.append("at least one live browser recording had no frames or exceeded its frame budget")
        if seconds >= 120 and (report.get("saturatedRecordingFrames") is None or
                               not 1 <= integer(report, "saturatedRecordingFrames") <= 240):
            problems.append("no valid browser recording reached its retention limit")
        if any(not increases([integer(row, key) for row in rows]) for key in ("observedSnapshots", "observedDeltas")):
            problems.append("at least one browser cycle did not receive new observation frames")
        if [integer(row, "reconnects") for row in rows] != list(range(1, len(rows) + 1)):
            problems.append("at least one browser cycle did not complete a reconnect")
    else:
        keys = ("heapBytes", "goroutines")
        if any(integer(row, "openStreams") or integer(row, "frames") == 0 for row in rows):
            problems.append("a runtime checkpoint retained stream slots or had no observation frames")
    for key in keys:
        for row in rows:
            integer(row, key)

    result = {"mode": mode, "requestedMs": duration_ms, "lastCheckpointMs": elapsed[-1],
              "samples": len(rows), "problems": problems, "windows": medians(rows, duration_ms, keys)}
    if mode == "browser":
        result["latencyMs"] = {
            key: {"median": median(values), "max": max(values)}
            for key in ("startupMs", "reconnectMs")
            if (values := [integer(row, key) for row in rows if key in row])
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("runtime", "browser"))
    parser.add_argument("report", type=Path)
    parser.add_argument("--seconds", type=int, required=True)
    args = parser.parse_args()
    if args.seconds < 15:
        parser.error("duration must be at least 15 seconds")
    try:
        data = json.loads(args.report.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("report must be a JSON object")
        result = review(data, args.mode, args.seconds)
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        return 2
    print(json.dumps(result, sort_keys=True))
    return int(bool(result["problems"]))


if __name__ == "__main__":
    raise SystemExit(main())
