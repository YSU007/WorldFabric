from contextlib import redirect_stderr
from io import StringIO
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import capacity_resources as resources
import linux_io
import verify_wal_media as verifier
import wal_media_experiment as experiment


class LinuxIOTests(unittest.TestCase):
    def test_kernel_counters_keep_devices_and_never_fill_missing_sources(self):
        with TemporaryDirectory() as tmp:
            proc = Path(tmp) / "proc"
            fs = Path(tmp) / "cgroup"
            leaf = fs / "fixture"
            leaf.mkdir(parents=True)
            (proc / "self").mkdir(parents=True)
            (proc / "pressure").mkdir()
            (proc / "pressure/io").write_text(
                "some avg10=11.12 avg60=9.80 avg300=2.30 total=1220\n"
                "full avg10=3.32 avg60=1.50 avg300=0.00 total=232\n")
            (proc / "diskstats").write_text(
                "8 0 sda 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17\n"
                "8 1 sda1 30 20 10 0 4 0 3 2 1 0 0\n")
            (proc / "self/cgroup").write_text("0::/fixture\n")
            (proc / "self/mountinfo").write_text(f"32 22 0:17 / {fs} rw - cgroup2 cgroup rw\n")
            pid = os.getpid() + 2
            target = SimpleNamespace(process=SimpleNamespace(pid=pid, poll=lambda: None))
            (leaf / "cgroup.procs").write_text(f"{os.getpid()}\n{pid}\n")
            (leaf / "io.stat").write_text("8:0 rbytes=4096 wbytes=4242 rios=4 wios=3 dbytes=0 dios=0\n")
            with (patch.object(linux_io, "PROC", proc), patch.object(linux_io, "CGROUP", fs),
                  patch.object(linux_io.platform, "system", return_value="Linux")):
                row = linux_io.sample([target])
                self.assertEqual(row["unavailable"], {})
                self.assertEqual(row["values"]["pressure"]["some"]["total_us"], 1220)
                self.assertEqual(row["values"]["diskstats"]["8:0"]["flush_ms"], 17)
                self.assertEqual(row["values"]["diskstats"]["8:1"]["read_sectors"], 10)
                self.assertNotIn("flush_ms", row["values"]["diskstats"]["8:1"])
                self.assertEqual(row["values"]["cgroup"]["8:0"]["wbytes"], 4242)
                (leaf / "cgroup.procs").write_text(f"{os.getpid()}\n")
                unshared = linux_io.sample([target])
                self.assertNotIn("cgroup", unshared["values"])
                self.assertIn("cgroup", unshared["unavailable"])
                (proc / "self/cgroup").write_text("0::/\n")
                (fs / "cgroup.procs").write_text(f"{os.getpid()}\n{pid}\n")
                (fs / "io.stat").write_text((leaf / "io.stat").read_text())
                (proc / "diskstats").unlink()
                self.assertEqual(set(linux_io.sample([target])["unavailable"]), {"cgroup", "diskstats"})

    def test_proc_reads_are_bounded_and_non_linux_opens_no_files(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "over-limit"
            path.write_text("x" * 9)
            with self.assertRaisesRegex(ValueError, "byte budget"):
                linux_io._read(path, 8)
        with (patch.object(linux_io.platform, "system", return_value="Darwin"),
              patch.object(linux_io, "_read", side_effect=AssertionError("must not read procfs"))):
            result = linux_io.sample([])
        self.assertEqual(result["values"], {})
        self.assertEqual(set(result["unavailable"]), linux_io.SOURCES.keys())

    def test_io_sampling_does_not_wait_for_etcd_and_defaults_to_off(self):
        entered, release, sampled = Event(), Event(), Event()
        target = resources.ResourceTarget("capacity-0", "etcd", None, "http://127.0.0.1:1")

        def etcd_probe(_endpoint):
            entered.set()
            if not release.wait(5):
                raise ValueError("test awaited etcd release")
            return {"series": {}}

        def io_probe(_targets):
            sampled.set()
            return {"values": {}, "unavailable": dict.fromkeys(linux_io.SOURCES, "test unavailable")}

        with (patch.object(resources, "wait_for_workload_start", return_value=17),
              patch.object(resources, "fetch_etcd_metrics", etcd_probe),
              patch.object(linux_io, "sample", io_probe)):
            with resources.collect_resources(Path("marker"), (target,), 0, 0) as default:
                self.assertIsNone(default.linux_io_capture)
                self.assertFalse(sampled.is_set())
            with resources.collect_resources(Path("marker"), (target,), 1000, 0, linux_io_ms=1000) as capture:
                try:
                    self.assertTrue(entered.wait(2))
                    self.assertTrue(sampled.wait(2))
                    self.assertFalse(release.is_set())
                    self.assertIsNotNone(capture.linux_io_capture)
                finally:
                    release.set()
            self.assertEqual(len(capture.samples), 1)
            self.assertEqual(len(capture.linux_io_capture.samples), 1)

    def test_optional_missing_sample_does_not_change_storage_gate(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            capture = resources.ResourceCapture({}, ())
            io = resources.ResourceCapture({"linux_io": 1000}, (), marker_ns=200)
            capture.linux_io_capture = io
            for start, end in ((199, 200), (200, 201), (500, 501)):
                io.save({"kind": "linux_io", "started_unix_ns": start, "ended_unix_ns": end,
                         "started_monotonic_ns": start - 100, "ended_monotonic_ns": end - 100,
                         "values": {"pressure": {"some": {"total_us": 500}}},
                         "unavailable": {"diskstats": "permission denied", "cgroup": "source not present"}})
            report = {"workload_started_unix_ns": 200, "workload_ended_unix_ns": 500, "workload": {"elapsed_ns": 300}}
            resources.write_resource_observation(root, capture, report, "mmo", None)
            self.assertFalse((root / "resource-observation.json").exists())
            observation = linux_io.verify_observation(root, 200, 500, 1000)
            self.assertEqual(observation["coverage"], {"pressure": 1, "diskstats": 0, "cgroup": 0})
            self.assertEqual((observation["status"], observation["received"], observation["in_window"]), ("partial", 3, 1))
            path = root / linux_io.SAMPLES
            row = json.loads(path.read_text())
            row["started_unix_ns"] = 199
            path.write_text(json.dumps(row) + "\n")
            with self.assertRaisesRegex(ValueError, "outside the workload"):
                linux_io.verify_observation(root, 200, 500, 1000)

    def test_wal_driver_and_verifier_bind_selected_interval_without_altering_workload(self):
        base = experiment.mmo_capacity_args("durable-cross-10k", duration_seconds=600)
        selected = experiment.mmo_capacity_args("durable-cross-10k", duration_seconds=600, linux_io_sample_ms=1000)
        self.assertEqual(selected, base + [linux_io.FLAG, "1000"])
        verifier.check_cross_10k_command(selected, {}, {}, False, duration_seconds=600, linux_io_sample_ms=1000)
        with self.assertRaisesRegex(ValueError, "recorded process arguments"):
            verifier.check_cross_10k_command(selected, {}, {}, False, duration_seconds=600)
        with self.assertRaisesRegex(ValueError, "must be 0 or between"):
            experiment.mmo_capacity_args("durable-cross-10k", linux_io_sample_ms=999)
        with (patch("sys.argv", ["verify", "/missing-evidence", "/missing-output", "A1", linux_io.FLAG, "1000"]),
              redirect_stderr(StringIO()) as err, self.assertRaises(SystemExit) as failed):
            verifier.main()
        self.assertEqual(failed.exception.code, 2)
        self.assertIn("durable-cross-10k", err.getvalue())


if __name__ == "__main__":
    unittest.main()
