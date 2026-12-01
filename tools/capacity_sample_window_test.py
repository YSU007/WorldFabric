from argparse import Namespace
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from capacity_resources import ResourceCapture, ResourceTarget, write_resource_observation
from capacity_sample_window import RAW_RESOURCES, SampleWindow
import verify_wal_media as verify
from worker_cadence import check_worker_tick_gate, summarize_worker_ticks, write_worker_cadence


NS = 1_000_000_000
START = 2_000_000_000_000_000_000
DURATION = 600 * NS
END = START + DURATION
WINDOW = SampleWindow(guaranteed=(10 * NS, 610 * NS), possible=(9 * NS, 611 * NS),
                      marker_unix_ns=START + 275_000_000)
REPORT = {"workload_started_unix_ns": START, "workload_ended_unix_ns": END,
          "workload": {"elapsed_ns": DURATION}}
ARGS = Namespace(profile_worker=None, worker_gomaxprocs=4, etcd_gomaxprocs=4, bot_gomaxprocs=4)


def interval(second):
    monotonic = second * NS
    wall = START + 3600 * NS + monotonic
    return {"started_monotonic_ns": monotonic, "ended_monotonic_ns": monotonic + 100,
            "started_unix_ns": wall, "ended_unix_ns": wall + 100}


def tick(second, attempts, failures=0, **fields):
    return {**interval(second), "worker": "node-0", "attempts": attempts, "failures": failures,
            "motion_batches": {"rows_acknowledged": attempts}, **fields}


def summarize(samples, sample_window=WINDOW):
    return summarize_worker_ticks(samples, REPORT, ["node-0"], sample_window=sample_window)


def write_rows(path, samples):
    path.write_text("".join(json.dumps(row) + "\n" for row in samples))


class SampleWindowTests(unittest.TestCase):
    def test_admission_uses_native_monotonic_and_inclusive_bounds(self):
        self.assertTrue(WINDOW.contains(interval(10)))
        self.assertFalse(WINDOW.contains(interval(610)))
        self.assertTrue(WINDOW.overlaps(interval(611)))
        self.assertFalse(WINDOW.overlaps(interval(612)))
        for field in ("started_monotonic_ns", "ended_monotonic_ns"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "local sampling"):
                WINDOW.contains({**interval(10), field: True})
        with self.assertRaises(ValueError):
            SampleWindow(guaranteed=(1, 3), possible=(2, 4), marker_unix_ns=1)

    def test_partial_scrape_span_cannot_make_full_window_gate_pass(self):
        samples = [tick(12, 100), tick(602, 10_800)]
        baseline = summarize(samples, None)
        self.assertNotIn("sample_window", baseline)
        self.assertEqual(baseline["workers"]["node-0"]["status"], "unavailable")
        summary = summarize(samples)
        worker = summary["workers"]["node-0"]
        self.assertGreater(worker["success_hz"], 18)
        self.assertAlmostEqual(worker["conservative_success_hz"], 10_700 / 600)
        self.assertIn("full-window", check_worker_tick_gate(summary, 18)["failures"][0])
        passing = summarize([samples[0], tick(602, 10_900)])
        self.assertEqual(passing["workers"]["node-0"]["conservative_success_hz"], 18)
        self.assertFalse(check_worker_tick_gate(passing, 18)["failures"])

    def test_possible_window_scrape_error_and_tick_failure_are_rejected(self):
        definite = [tick(12, 100), tick(602, 10_900)]
        scrape_error = summarize([*definite, tick(611, 10_901, error="late scrape")])
        self.assertEqual(scrape_error["workers"]["node-0"]["scrape_errors"], 1)
        self.assertTrue(check_worker_tick_gate(scrape_error, 18)["failures"])
        uncertain_tick = summarize([*definite, tick(611, 10_902, failures=1)])
        self.assertEqual(uncertain_tick["workers"]["node-0"]["possible_tick_failures"], 1)
        self.assertTrue(check_worker_tick_gate(uncertain_tick, 18)["failures"])
        outside = summarize([*definite, tick(612, 10_901, error="outside")])
        self.assertFalse(check_worker_tick_gate(outside, 18)["failures"])

    def test_independent_worker_verifier_binds_window_and_retains_ambiguous_failures(self):
        samples = [tick(12, 100), tick(602, 10_900)]
        with TemporaryDirectory() as directory:
            path = Path(directory)
            raw = path / "worker-ticks.jsonl"
            write_rows(raw, samples)
            for phase in ("before", "after"):
                (path / f"worker-0-{phase}.prom").write_text(
                    'dwe_world_worker_info{node="node-0",incarnation="fixture"} 1\n'
                    'dwe_world_tick_failures_total 0\n'
                )
            write_worker_cadence(path, REPORT, ["node-0"], 250, 18, sample_window=WINDOW)
            cadence = verify.read(path / "worker-cadence.json")
            results = verify.worker_samples(path, START, END, cadence, 1, sample_window=WINDOW)
            worker = results["node-0"]
            self.assertEqual(worker["conservative_success_hz"], 18)
            self.assertEqual(worker["samples"][0][:2], [2 * NS, 2 * NS + 100])
            with self.assertRaisesRegex(ValueError, "sample window differs"):
                verify.worker_samples(path, START, END, cadence, 1)
            write_rows(raw, [*samples, tick(611, 10_902, failures=1)])
            with self.assertRaisesRegex(ValueError, "Tick failures in the possible"):
                verify.worker_samples(path, START, END, cadence, 1, sample_window=WINDOW)
            write_rows(raw, [*samples, tick(611, 10_902, error="unreadable")])
            with self.assertRaisesRegex(ValueError, "scrape failed in the possible"):
                verify.worker_samples(path, START, END, cadence, 1, sample_window=WINDOW)

    def test_tick_failure_after_last_raw_sample_is_caught_by_owned_snapshot(self):
        samples = [tick(12, 100), tick(602, 10_900)]
        with TemporaryDirectory() as directory:
            path = Path(directory)
            write_rows(path / "worker-ticks.jsonl", samples)
            for phase, failures in (("before", 0), ("after", 1)):
                (path / f"worker-0-{phase}.prom").write_text(
                    'dwe_world_worker_info{node="node-0",incarnation="fixture"} 1\n'
                    f'dwe_world_tick_failures_total {failures}\n'
                )
            summary = write_worker_cadence(path, REPORT, ["node-0"], 250, 18, sample_window=WINDOW)
            worker = summary["workers"]["node-0"]
            self.assertEqual((worker["possible_tick_failures"], worker["bracketed_tick_failures"]), (0, 1))
            self.assertTrue(summary["gate"]["failures"])
            cadence = verify.read(path / "worker-cadence.json")
            with self.assertRaisesRegex(ValueError, "Tick failures in the bracketed"):
                verify.worker_samples(path, START, END, cadence, 1, sample_window=WINDOW)


class ResourceWindowTests(unittest.TestCase):
    def capture(self):
        targets = tuple(ResourceTarget(f"capacity-{i}", "etcd", Namespace(pid=100 + i)) for i in range(3))
        capture = ResourceCapture({"etcd": 2000}, targets, marker_ns=WINDOW.marker_unix_ns)
        for second, count in ((8, 0), (12, 1), (602, 2)):
            for i, target in enumerate(targets):
                series = dict(zip(verify.ROLE_SERIES, (1, int(i == 0), 1, 42), strict=True))
                for stem in verify.HISTOGRAMS.values():
                    series.update({
                        stem + '_bucket{le="1"}': count,
                        stem + '_bucket{le="+Inf"}': count,
                        stem + '_count': count, stem + '_sum': count,
                    })
                capture.save({**interval(second), "kind": "etcd", "name": target.name, "series": series})
        return capture

    def test_causal_resource_retains_raw_and_verifies_exact_selected_subset(self):
        capture = self.capture()
        with TemporaryDirectory() as directory:
            path = Path(directory)
            write_resource_observation(path, capture, REPORT, "mmo", ARGS, sample_window=WINDOW)
            manifest = verify.read(path / "resource-observation.json")
            raw = path / RAW_RESOURCES
            self.assertEqual(raw.read_bytes(), "".join(capture.samples).encode())
            self.assertEqual(manifest["raw_sha256"], sha256(raw.read_bytes()).hexdigest())
            self.assertEqual((manifest["received"], manifest["in_window"]), (9, 6))
            resources = verify.storage_samples(path, START, END, sample_window=WINDOW)
            self.assertEqual(resources["leader"], "capacity-0")
            self.assertEqual(resources["voters"]["capacity-0"]["role_samples"][0][:2], [2 * NS, 2 * NS + 100])
            selected = path / "resource-samples.jsonl"
            selected.write_text(selected.read_text().splitlines()[0] + "\n")
            with self.assertRaisesRegex(ValueError, "selected resource samples"):
                verify.storage_samples(path, START, END, sample_window=WINDOW)
            raw.write_bytes(raw.read_bytes() + b" ")
            with self.assertRaisesRegex(ValueError, "digest differs"):
                verify.storage_samples(path, START, END, sample_window=WINDOW)

    def test_possible_error_fails_closed_and_never_discards_raw(self):
        capture = self.capture()
        capture.save({**interval(611), "kind": "etcd", "name": "capacity-0", "error": "uncertain"})
        with TemporaryDirectory() as directory:
            path = Path(directory)
            write_resource_observation(path, capture, REPORT, "mmo", ARGS, sample_window=WINDOW)
            manifest = verify.read(path / "resource-observation.json")
            self.assertEqual(manifest["status"], "unavailable")
            self.assertEqual(manifest["possible_window_errors"], 1)
            self.assertEqual(manifest["in_window_errors"], 0)
            self.assertIn(b"uncertain", (path / RAW_RESOURCES).read_bytes())
            with self.assertRaisesRegex(ValueError, "possible workload window"):
                verify.calibrated_resource_rows(path, manifest, WINDOW)

    def test_failed_calibration_retains_raw_without_nominal_selection(self):
        capture = self.capture()
        with TemporaryDirectory() as directory:
            path = Path(directory)
            write_resource_observation(path, capture, REPORT, "mmo", ARGS, retain_raw=True)
            manifest = verify.read(path / "resource-observation.json")
            self.assertEqual(manifest["status"], "unavailable")
            self.assertNotIn("sample_window", manifest)
            self.assertFalse((path / "resource-samples.jsonl").exists())
            self.assertEqual((path / RAW_RESOURCES).read_bytes(), "".join(capture.samples).encode())


if __name__ == "__main__":
    unittest.main()
