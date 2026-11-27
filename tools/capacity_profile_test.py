import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import Mock, patch

import worker_profile


SECOND = 1_000_000_000
START = 1_767_225_600 * SECOND
REPORT = {
    "workload_started_unix_ns": START,
    "workload_ended_unix_ns": START + 10 * SECOND,
    "rounds_completed": 200,
    "workload": {"elapsed_ns": 10 * SECOND},
}
PROFILE = gzip.compress(b"example pprof envelope")


def completed_capture(**replace):
    values = {
        "worker": 1,
        "seconds": 5,
        "marker_ns": START,
        "request_start_ns": START + SECOND,
        "request_end_ns": START + 6 * SECOND,
        "request_duration_ns": 5 * SECOND,
        "payload": PROFILE,
    }
    return worker_profile._Capture(**{**values, **replace})


class WorkerProfileTests(unittest.TestCase):
    def test_capture_waits_for_the_start_marker(self):
        begun = Event()

        def fetch(address, seconds):
            self.assertEqual((address, seconds), ("127.0.0.1:4321", 5))
            begun.set()
            return PROFILE

        with TemporaryDirectory() as path, patch.object(worker_profile, "_fetch_cpu_profile", side_effect=fetch):
            start = Path(path) / "start"
            start.touch()  # The bot has not yet published a timestamp.
            with worker_profile.capture_worker_cpu(1, "127.0.0.1:4321", 5, start) as capture:
                self.assertFalse(begun.is_set())
                with start.open("w") as writer:
                    writer.write(f"{START}\n")
                self.assertTrue(begun.wait(timeout=1))
            self.assertIsNone(capture.error)
            self.assertEqual(capture.marker_ns, START)
            self.assertEqual(capture.payload, PROFILE)

    def test_ending_the_bot_without_a_marker_skips_the_request(self):
        with TemporaryDirectory() as path, patch.object(worker_profile, "_fetch_cpu_profile") as fetch:
            start = Path(path) / "no-start"
            with worker_profile.capture_worker_cpu(0, "127.0.0.1:4321", 5, start) as capture:
                pass
            self.assertIn("start marker was not observed", capture.error)
            fetch.assert_not_called()

    def test_only_valid_contained_profiles_are_published(self):
        valid = completed_capture()
        with TemporaryDirectory() as path:
            dest = Path(path)
            self.assertIsNone(worker_profile.write_worker_profile(dest, valid, REPORT))
            self.assertEqual((dest / "worker-1-cpu.pprof").read_bytes(), PROFILE)
            evidence = json.loads((dest / "worker-1-cpu-profile.json").read_text())
            self.assertEqual(evidence["status"], "captured")
            self.assertEqual(evidence["bytes"], len(PROFILE))
            self.assertEqual(evidence["marker_unix_ns"], REPORT["workload_started_unix_ns"])

    def test_failure_preserves_metadata_without_profile(self):
        cases = (
            (completed_capture(request_start_ns=START - 1), REPORT, "outside"),
            (completed_capture(request_end_ns=START + 10 * SECOND + 1), REPORT, "outside"),
            (completed_capture(marker_ns=START + 1), REPORT, "disagrees"),
            (completed_capture(request_duration_ns=4 * SECOND), REPORT, "before the requested duration"),
            (completed_capture(), {**REPORT, "workload": {"elapsed_ns": 1}}, "inconsistent"),
            (completed_capture(), {**REPORT, "rounds_completed": 0}, "unavailable"),
            (completed_capture(error="diagnostics timed out"), {}, "timed out"),
            (completed_capture(payload=PROFILE[:-4]), REPORT, "invalid gzip"),
        )
        for capture, report, expected in cases:
            with self.subTest(expected=expected), TemporaryDirectory() as path:
                dest = Path(path)
                issue = worker_profile.write_worker_profile(dest, capture, report)
                self.assertIn(expected, issue)
                self.assertEqual(list(dest.glob("*.pprof")), [])
                self.assertEqual(list(dest.glob("*.tmp")), [])
                evidence = json.loads((dest / "worker-1-cpu-profile.json").read_text())
                self.assertEqual(evidence["status"], "unavailable")
                self.assertEqual(evidence["issue"], issue)
                self.assertNotIn("file", evidence)

    def test_fetch_uses_direct_loopback_and_checks_response_bounds(self):
        with self.assertRaisesRegex(ValueError, "loopback"):
            worker_profile._fetch_cpu_profile("example.com:4321", 5)
        for length, payload, failure in ((len(PROFILE), PROFILE, None),
                                         (len(PROFILE) + 1, PROFILE, "truncated"),
                                         (None, b"1234", "response limit")):
            connection = Mock()
            response = connection.getresponse.return_value
            response.status = 200
            response.getheader.return_value = "application/octet-stream"
            response.length = length
            response.read.return_value = payload
            limit = len(PROFILE) if failure != "response limit" else 3
            with self.subTest(failure=failure), patch.object(worker_profile, "HTTPConnection", return_value=connection),                     patch.object(worker_profile, "_PROFILE_MAX_BYTES", limit):
                if failure is None:
                    self.assertEqual(worker_profile._fetch_cpu_profile("127.0.0.1:4321", 5), PROFILE)
                else:
                    with self.assertRaisesRegex(ValueError, failure):
                        worker_profile._fetch_cpu_profile("127.0.0.1:4321", 5)
                connection.request.assert_called_once_with(
                    "GET", "/debug/pprof/profile?seconds=5", headers={"Connection": "close"},
                )
                response.read.assert_called_once_with(limit + 1)
                connection.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
