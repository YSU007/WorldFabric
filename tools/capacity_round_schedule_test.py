from contextlib import nullcontext
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity
from workload_schedule import go_duration_ns


SECOND = 1_000_000_000
START = 1_767_225_600 * SECOND
REPORT = {
    "scenario": "mmo",
    "movers": 256,
    "round_interval_ns": 5 * SECOND,
    "duration_requested_ns": 60 * SECOND,
    "rounds_requested": 12,
    "rounds_completed": 12,
    "round_schedule": {"started": 12, "missed": 0, "interrupted": 0, "overran_slot": 0},
    "cadence_lag_ns": {"max": 250_000_000},
    "workload_started_unix_ns": START,
    "workload_ended_unix_ns": START + 60 * SECOND,
    "workload": {"elapsed_ns": 60 * SECOND, "operations": {"input": {"attempts": 3072}}},
}


class BotRoundScheduleTests(unittest.TestCase):
    def test_go_duration_is_canonicalized_to_exact_nanoseconds(self):
        self.assertEqual(go_duration_ns("1h2m3.004005006s"), 3_723_004_005_006)
        self.assertEqual(go_duration_ns("+.010µs1ns1.5μs"), 1511)
        self.assertEqual(go_duration_ns("9223372036854775807ns"), (1 << 63) - 1)
        for invalid in ("0s", "-1s", "1", "1s/2", "1.ss", "9223372036854775808ns"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                go_duration_ns(invalid)

    def test_fixed_window_and_exact_start_lag_threshold(self):
        summary = capacity.summarize_bot_schedule(REPORT, None, 250)
        self.assertEqual(summary["failures"], [])
        self.assertEqual(summary["expected_input_attempts"], 3072)
        self.assertEqual(summary["input_attempts"], 3072)
        self.assertEqual(summary["max_start_lag_ns"], 250_000_000)
        late = {**REPORT, "cadence_lag_ns": {"max": 250_000_001}}
        rejected = capacity.summarize_bot_schedule(late, None, 250)
        self.assertEqual(rejected["failures"], ["maximum start lag 250000001 ns exceeds 250 ms"])
        self.assertEqual(capacity.summarize_bot_schedule(late, None, None)["failures"], [])

    def test_partial_and_overlapping_slots_have_exact_counts(self):
        partial = {
            **REPORT, "rounds_completed": 9,
            "round_schedule": {"started": 10, "missed": 2, "interrupted": 1, "overran_slot": 3},
            "workload": {**REPORT["workload"], "operations": {"input": {"attempts": 2500}}},
        }
        summary = capacity.summarize_bot_schedule(partial, None, None)
        self.assertEqual(summary["failures"], [
            "2 unstarted and 1 interrupted of 12 rounds",
            "3 of 10 rounds overran their assigned slots",
            "recorded 2500 MMO inputs, expected 3072",
        ])
        self.assertEqual(summary["started"], 10)
        self.assertEqual(summary["rounds_completed"], 9)

    def test_fractional_and_sample_windows(self):
        partial = {**REPORT, "duration_requested_ns": 60 * SECOND + 1, "workload_ended_unix_ns": START + 60 * SECOND + 1}
        issues = capacity.summarize_bot_schedule(partial, None, None)["failures"]
        self.assertEqual(issues, [
            "requested 12 rounds, expected 13 in the duration",
            "workload window did not cover the requested duration",
        ])
        overrun = {**REPORT, "workload_ended_unix_ns": START + 60 * SECOND + 1}
        self.assertIn("workload window did not cover the requested duration",
                      capacity.summarize_bot_schedule(overrun, None, None)["failures"])
        sampled = {**REPORT, "duration_requested_ns": 0}
        self.assertEqual(capacity.summarize_bot_schedule(sampled, 12, None)["failures"], [])
        self.assertEqual(capacity.summarize_bot_schedule(sampled, 13, None)["failures"],
                         ["requested 12 rounds, expected 13 samples"])

    def test_malformed_counters_cannot_pass(self):
        for report in (
            {},
            {**REPORT, "round_schedule": None},
            {**REPORT, "round_schedule": {**REPORT["round_schedule"], "missed": False}},
            {**REPORT, "round_schedule": {**REPORT["round_schedule"], "started": 11}},
            {**REPORT, "cadence_lag_ns": None},
        ):
            with self.subTest(report=report):
                self.assertTrue(capacity.summarize_bot_schedule(report, None, None)["failures"])

    def test_capacity_keeps_worker_and_bot_reports_when_pacing_fails(self):
        incomplete = {
            **REPORT, "rounds_completed": 11,
            "round_schedule": {"started": 11, "missed": 1, "interrupted": 0, "overran_slot": 0},
            "workload": {**REPORT["workload"], "operations": {"input": {"attempts": 2816}}},
        }

        def mock_command(command, **kwargs):
            if command[:2] == ["go", "build"]:
                return subprocess.CompletedProcess(command, 0)
            self.assertIn("-round-interval", command)
            self.assertEqual(command[command.index("-round-interval") + 1], "5s")
            self.assertEqual(command[command.index("-duration") + 1], "60s")
            mesh_config = Path(command[command.index("-mesh") + 1])
            self.assertEqual(json.loads(mesh_config.read_text())["durable_motion_batch_size"], 94)
            kwargs["stdout"].write(json.dumps(incomplete))
            return subprocess.CompletedProcess(command, 0)

        def worker_summary(dest, report, workers, interval, min_hz):
            self.assertEqual(report, {**incomplete, "replica_spatial_index": False})
            self.assertEqual(interval, 250)
            summary = {"gate": {"failures": ["worker cadence low"], "min_hz": min_hz}}
            (dest / "worker-cadence.json").write_text(json.dumps(summary))
            return summary

        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            argv = ["capacity.py", "--output", str(output), "--scenarios", "mmo", "--workers", "1",
                    "--duration", "60s", "--round-interval", "5s", "--max-bot-start-lag-ms", "250",
                    "--durable-motion-batch-size", "94", "--tick-sample-ms", "250", "--min-worker-tick-hz", "18"]
            with (
                patch.object(sys, "argv", argv),
                patch.object(capacity.shutil, "which", return_value="etcd"),
                patch.object(capacity, "addresses", return_value=["127.0.0.1:1000"] * 4),
                patch.object(capacity, "start_etcd", return_value=["http://127.0.0.1:1000"]),
                patch.object(capacity, "process", return_value=nullcontext(None)),
                patch.object(capacity, "wait_ready"),
                patch.object(capacity, "sample_metrics"),
                patch.object(capacity, "collect_worker_ticks", return_value=nullcontext(None)),
                patch.object(capacity.subprocess, "run", side_effect=mock_command),
                patch.object(capacity, "write_worker_cadence", side_effect=worker_summary),
                self.assertRaisesRegex(SystemExit, "Bot schedule gate failed"),
            ):
                capacity.main()
            evidence = output / "mmo-1"
            schedule = json.loads((evidence / "bot-schedule.json").read_text())
            self.assertEqual(schedule["missed"], 1)
            self.assertEqual(schedule["input_attempts"], 2816)
            self.assertEqual(schedule["expected_input_attempts"], 3072)
            self.assertTrue((evidence / "worker-cadence.json").is_file())
            self.assertTrue((evidence / "report.json").is_file())


if __name__ == "__main__":
    unittest.main()
