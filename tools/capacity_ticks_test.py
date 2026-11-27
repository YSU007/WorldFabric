import unittest

from worker_cadence import check_worker_tick_gate, summarize_worker_ticks, tick_counters


SECOND = 1_000_000_000
START = 1_767_225_600 * SECOND
WINDOW = {
    "workload_started_unix_ns": START,
    "workload_ended_unix_ns": START + 10 * SECOND,
    "workload": {"elapsed_ns": 10 * SECOND},
}


def sample(at, attempts, failures, worker="node-0", **values):
    row = {
        "worker": worker,
        "started_unix_ns": START + at - 1_000,
        "ended_unix_ns": START + at + 1_000,
        "started_monotonic_ns": 20 * SECOND + at - 1_000,
        "ended_monotonic_ns": 20 * SECOND + at + 1_000,
        "attempts": attempts,
        "failures": failures,
    }
    row.update(values)
    return row


class WorkerTickEvidenceTests(unittest.TestCase):
    def test_counter_parser_rejects_missing_repeated_and_invalid_values(self):
        valid = b"""# TYPE dwe_world_ticks_total counter
dwe_world_ticks_total 9007199254740993
dwe_world_tick_failures_total 3
dwe_world_tick_failures_total_labeled{cause="unknown"} 5
"""
        self.assertEqual(tick_counters(valid), (9007199254740993, 3))
        cases = (
            b"",
            valid + b"dwe_world_ticks_total 3\n",
            valid.replace(b"9007199254740993", b"2"),
            valid.replace(b"9007199254740993", b"1.9"),
            valid.replace(b"9007199254740993", b"-1"),
        )
        for invalid in cases:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                tick_counters(invalid)

    def test_rates_cover_only_complete_scrapes_inside_workload(self):
        rows = [
            sample(-SECOND, 3, 1),
            sample(0, 5, 2),  # overlaps start
            sample(SECOND, 100, 5),
            sample(2 * SECOND, 80, 0, worker="node-1"),
            sample(9 * SECOND, 260, 13),
            sample(10 * SECOND, 280, 14),  # overlaps end
            sample(11 * SECOND, 300, 20),
        ]
        report = summarize_worker_ticks(iter(rows), WINDOW, ("node-0", "node-1"))
        worker = report["workers"]["node-0"]
        self.assertEqual(worker["status"], "measured")
        self.assertEqual(worker["samples"], 2)
        self.assertEqual((worker["attempts"], worker["failures"], worker["successes"]), (160, 8, 152))
        self.assertEqual(worker["covered_ns"], 8 * SECOND)
        self.assertEqual(worker["coverage"], 0.8)
        self.assertEqual((worker["attempt_hz"], worker["success_hz"]), (20, 19))
        self.assertEqual(report["workers"]["node-1"]["issue"], "insufficient_samples")
        gate = check_worker_tick_gate(report, 20)
        self.assertEqual(len(gate["failures"]), 2)
        self.assertEqual(check_worker_tick_gate({"workers": {"node-0": worker}}, 19)["failures"], [])

    def test_gate_checks_restarts_missing_data_errors_and_partial_coverage(self):
        cases = {
            "counter_reset": [
                sample(SECOND, 100, 1), sample(5 * SECOND, 1, 0), sample(9 * SECOND, 101, 2),
            ],
            "insufficient_samples": [
                sample(SECOND, 10, 0), sample(2 * SECOND, 0, 0, error="unavailable"),
            ],
            "unordered_samples": [
                sample(5 * SECOND, 60, 0), sample(SECOND, 100, 0),
            ],
            "inconsistent_counter_delta": [
                sample(SECOND, 100, 10), sample(9 * SECOND, 105, 16),
            ],
            "inconsistent_clock_window": [
                sample(SECOND, 100, 10),
                sample(9 * SECOND, 150, 14, started_monotonic_ns=39 * SECOND, ended_monotonic_ns=39 * SECOND),
            ],
        }
        for expected, rows in cases.items():
            with self.subTest(expected=expected):
                report = summarize_worker_ticks(rows, WINDOW, ("node-0",))
                self.assertEqual(report["workers"]["node-0"]["issue"], expected)
                self.assertEqual(len(check_worker_tick_gate(report, 15)["failures"]), 1)
        report = summarize_worker_ticks([sample(SECOND, 0, 0)], {"workload": {"elapsed_ns": 1}}, ("node-0",))
        self.assertEqual(report["workers"]["node-0"]["issue"], "workload_window_unavailable")
        short = summarize_worker_ticks([sample(3 * SECOND, 0, 0), sample(4 * SECOND, 500, 0)], WINDOW, ("node-0",))
        self.assertIn("coverage", check_worker_tick_gate(short, 15)["failures"][0])
        rows = [sample(SECOND, 0, 0), sample(2 * SECOND, 0, 0, error="request failed"), sample(9 * SECOND, 200, 0)]
        report = summarize_worker_ticks(rows, WINDOW, ("node-0",))
        self.assertIn("1 scrape errors", check_worker_tick_gate(report, 15)["failures"][0])


if __name__ == "__main__":
    unittest.main()
