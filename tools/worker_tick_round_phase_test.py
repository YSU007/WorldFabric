import unittest
from decimal import Decimal

from worker_tick_round_phase import METRICS, summarize


SECOND = 1_000_000_000
START = 40 * SECOND
REPORT = {
    "paced": True,
    "round_interval_ns": 2 * SECOND,
    "workload_started_unix_ns": START,
    "workload_ended_unix_ns": START + 4 * SECOND,
}


def sample(worker, quarter, ticks, failures=0, scrape_ns=20):
    offset = quarter * SECOND // 4
    result = {
        "worker": worker, "attempts": ticks, "failures": failures,
        "started_unix_ns": START + offset, "ended_unix_ns": START + offset + scrape_ns,
        "started_monotonic_ns": offset, "ended_monotonic_ns": offset + scrape_ns,
    }
    for group, metric in METRICS:
        result[group] = {metric: {"count": ticks, "sum_seconds": Decimal(ticks) / 100}}
    return result


class TickRoundPhaseTest(unittest.TestCase):
    def test_weights_cadence_by_elapsed_time_and_excludes_crossing_scrapes(self):
        rows = [
            sample("x", -1, 3), sample("x", 0, 5), sample("x", 2, 11),
            sample("x", 3, 13, scrape_ns=SECOND // 4),
            sample("x", 4, 15), sample("x", 5, 18, failures=1),
            sample("x", 8, 21, failures=1), sample("x", 9, 25, failures=1),
            sample("x", 16, 30, failures=1),
            sample("y", 0, 1), sample("y", 1, 99),
        ]
        phase_a, phase_b = summarize(rows, REPORT, {"x"}, 1000)
        self.assertEqual(phase_a["worker_buckets"], 2)
        self.assertEqual(phase_a["successful_ticks"], 10)
        self.assertEqual(phase_a["weighted_worker_successful_hz"], Decimal("13.333"))
        self.assertEqual(phase_a["motion_lock_wait_ms"], Decimal("10"))
        self.assertEqual(phase_b["phase_start_ms"], 1000)
        self.assertEqual(phase_b["successful_ticks"], 2)
        self.assertEqual(phase_b["weighted_worker_successful_hz"], Decimal("8"))

    def test_rejects_restart_and_does_not_fill_missing_scrapes(self):
        with self.assertRaisesRegex(ValueError, "invalid tick counters"):
            summarize([sample("x", 0, 10), sample("x", 1, 1)], REPORT, set(), 1000)
        unavailable = dict(sample("x", 1, 1), error="scrape failed")
        with self.assertRaisesRegex(ValueError, "no complete pairs"):
            summarize([sample("x", 0, 10), unavailable, sample("x", 2, 12)], REPORT, set(), 1000)
        with self.assertRaisesRegex(ValueError, "bucket width dividing"):
            summarize([], REPORT, set(), 300)


if __name__ == "__main__":
    unittest.main()
