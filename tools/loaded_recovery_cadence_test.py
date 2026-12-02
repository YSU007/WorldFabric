import unittest

from loaded_recovery_cadence import summarize_unaffected_worker_cadence


BOT = {"workload_started_unix_ns": 10_000_000_000, "workload_ended_unix_ns": 11_000_000_000,
       "workload": {"elapsed_ns": 1_000_000_000}, "world_nodes": 3}
OPERATOR = {"source": "node-1", "successor": "standby", "unaffected_workers": ["node-0", "node-2"]}


def sample(worker, offset, attempts, failures):
    return {"worker": worker, "started_unix_ns": BOT["workload_started_unix_ns"] + offset,
            "ended_unix_ns": BOT["workload_started_unix_ns"] + offset,
            "started_monotonic_ns": 20_000_000_000 + offset, "ended_monotonic_ns": 20_000_000_000 + offset,
            "attempts": attempts, "failures": failures}


class LoadedRecoveryCadenceTests(unittest.TestCase):
    def test_uses_complete_offer_and_omits_only_the_expected_outage_workers(self):
        data = (
            sample("node-0", 50_000_000, 10, 0), sample("node-2", 50_000_000, 15, 1),
            {"worker": "node-1", "error": "source stopped"}, {"worker": "standby", "error": "still joining"},
            sample("node-0", 950_000_000, 28, 1), sample("node-2", 950_000_000, 34, 1),
        )
        report = summarize_unaffected_worker_cadence(data, BOT, OPERATOR)
        self.assertEqual(set(report["workers"]), {"node-0", "node-2"})
        source = report["workers"]["node-0"]
        self.assertGreater(source["sampled_success_hz"], 18)
        self.assertEqual(source["success_hz"], 17)
        self.assertEqual(report["gate"]["failures"], ["node-0: 17.000 successful Tick Hz below 18"])

    def test_refuses_a_healthy_worker_omission_and_flags_missing_samples(self):
        with self.assertRaisesRegex(ValueError, "every original active Worker"):
            summarize_unaffected_worker_cadence((), BOT, {**OPERATOR, "unaffected_workers": ["node-2"]})
        report = summarize_unaffected_worker_cadence((), BOT, OPERATOR)
        self.assertEqual(report["gate"]["failures"], ["node-0: insufficient_samples", "node-2: insufficient_samples"])
