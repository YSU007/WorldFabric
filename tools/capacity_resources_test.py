import argparse
import errno
from contextlib import ExitStack, contextmanager, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

import capacity
import capacity_resources as resources


class CapacityResourceTests(unittest.TestCase):
    def test_only_explicit_overrides_create_a_role_environment(self):
        with patch.dict(os.environ, {"GOMAXPROCS": "4"}):
            self.assertEqual(resources.role_env_options(None), {})
            self.assertEqual(resources.role_env_options(2)["env"]["GOMAXPROCS"], "2")
            self.assertEqual(os.environ["GOMAXPROCS"], "4")
            limits = resources.role_limits(self.args())
        self.assertEqual(limits, {
            "worker": {"gomaxprocs": "2", "source": "override"},
            "etcd": {"gomaxprocs": "3", "source": "override"},
            "bot": {"gomaxprocs": "4", "source": "environment"},
        })

    def test_storage_override_preserves_quorum_bootstrap_and_retention(self):
        with TemporaryDirectory() as tmp, ExitStack() as stack:
            root = Path(tmp)
            invocations, targets = [], []

            @contextmanager
            def process(command, _log, *, env):
                invocations.append((command, env["GOMAXPROCS"]))
                yield self.process(10 + len(invocations))

            with patch.object(capacity, "process", process), patch.object(capacity, "wait_ready"):
                urls = capacity.start_etcd(stack, "etcd", root, root,
                                           [f"127.0.0.1:{2400+i}" for i in range(3)],
                                           [f"127.0.0.1:{2500+i}" for i in range(3)],
                                           retention_seconds=60, gomaxprocs=2, targets=targets,
                                           quota_backend_bytes=4 << 30)
            self.assertEqual([limit for _, limit in invocations], ["2"] * 3)
            self.assertTrue(all("--auto-compaction-retention" in command for command, _ in invocations))
            self.assertEqual([command[command.index("--quota-backend-bytes") + 1] for command, _ in invocations],
                             [str(4 << 30)] * 3)
            self.assertEqual([target.endpoint for target in targets], urls)
            self.assertEqual([target.process.pid for target in targets], [11, 12, 13])
            layout = json.loads((root / "etcd-layout.json").read_text())
            self.assertEqual(len(layout["configured_members"]), 3)
            self.assertEqual(layout["quota_backend_bytes"], 4 << 30)

    def test_sample_arguments_are_opt_in_with_a_low_rate_floor(self):
        parser = argparse.ArgumentParser()
        resources.add_resource_arguments(parser)
        defaults = parser.parse_args([])
        resources.validate_resource_arguments(defaults)
        self.assertEqual((defaults.etcd_sample_ms, defaults.process_sample_ms), (0, 0))
        for flag, value in (("--etcd-sample-ms", "999"), ("--process-sample-ms", "60001"),
                            ("--worker-gomaxprocs", "0")):
            with self.subTest(flag=flag), self.assertRaisesRegex(ValueError, flag[2:]):
                resources.validate_resource_arguments(parser.parse_args([flag, value]))

    def test_one_ps_sample_tracks_real_pid_lifetime_and_preserves_cpu_time(self):
        snapshots = [
            resources.ResourceTarget("capacity-0", "etcd", self.process(14)),
            resources.ResourceTarget("node-0", "worker", self.process(81)),
            resources.ResourceTarget("bot", "bot", self.process(83, 0)),
        ]
        with patch.object(resources.subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 0, "14 0:01.25 1024\n81 1-00:00:02 4\n", "")) as ps:
            got = resources.process_metrics(snapshots)
        self.assertEqual(ps.call_args.args[0][2], "14,81")
        self.assertEqual(got["missing"], ["bot"])
        self.assertEqual(got["processes"], [
            {"name": "capacity-0", "role": "etcd", "pid": 14, "cpu_time_ns": 1_250_000_000, "rss_bytes": 1_048_576},
            {"name": "node-0", "role": "worker", "pid": 81, "cpu_time_ns": 86_402_000_000_000, "rss_bytes": 4096},
        ])

    def test_linux_proc_fallback_handles_comm_ticks_pages_and_process_exit(self):
        status = iter([None, 0])
        snapshots = [
            resources.ResourceTarget("capacity-0", "etcd", self.process(14)),
            resources.ResourceTarget("node-0", "worker", SimpleNamespace(pid=81, poll=lambda: next(status))),
            resources.ResourceTarget("bot", "bot", self.process(91)),
        ]
        with TemporaryDirectory() as temp:
            root = Path(temp)
            for pid in (14, 81):
                path = root / str(pid)
                path.mkdir()
                values = ["0"] * 27
                values[0], values[11], values[12], values[21] = "S", "225", "75", "7"
                (path / "stat").write_bytes(f"{pid} (odd name ) and (more) ".encode() + " ".join(values).encode())
            with (patch.object(resources.subprocess, "run", return_value=subprocess.CompletedProcess(
                    [], 1, "", "unsupported ps format")),
                  patch.object(resources.platform, "system", return_value="Linux"),
                  patch.object(resources, "_PROC_ROOT", root),
                  patch.object(resources.os, "sysconf", side_effect={"SC_CLK_TCK": 250, "SC_PAGE_SIZE": 16384}.get)):
                got = resources.process_metrics(snapshots)
        self.assertEqual(got, {
            "sample_source": "linux_proc", "missing": ["node-0", "bot"],
            "processes": [{"name": "capacity-0", "role": "etcd", "pid": 14,
                           "cpu_time_ns": 1_200_000_000, "rss_bytes": 114_688}],
        })

    def test_linux_proc_fallback_rejects_mismatched_pid(self):
        targets = [resources.ResourceTarget("node-0", "worker", self.process(14))]
        with (TemporaryDirectory() as temp,
              patch.object(resources.subprocess, "run", side_effect=FileNotFoundError("ps")),
              patch.object(resources.platform, "system", return_value="Linux"),
              patch.object(resources.os, "sysconf", return_value=100)):
            root = Path(temp)
            path = root / "14"
            path.mkdir()
            (path / "stat").write_bytes(b"15 (other) R " + b"0 " * 27)
            with patch.object(resources, "_PROC_ROOT", root), self.assertRaisesRegex(ValueError, "invalid Linux"):
                resources.process_metrics(targets)

    def test_unavailable_darwin_ps_uses_native_source_for_live_targets(self):
        targets = [resources.ResourceTarget("node-0", "worker", self.process(14)),
                   resources.ResourceTarget("bot", "bot", self.process(81, 0))]
        record = {"name": "node-0", "role": "worker", "pid": 14, "cpu_time_ns": 12, "rss_bytes": 4096}
        for error in (FileNotFoundError("ps"), PermissionError(errno.EPERM, "ps")):
            with (self.subTest(error=error), patch.object(resources.platform, "system", return_value="Darwin"),
                  patch.object(resources.subprocess, "run", side_effect=error),
                  patch("darwin_process_metrics.process_records", return_value=[record]) as native):
                result = resources.process_metrics(targets)
                native.assert_called_once_with({14: targets[0]})
                self.assertEqual(result, {"sample_source": "darwin_proc_pid_rusage_v2", "missing": ["bot"],
                                          "processes": [record]})

    def test_darwin_parse_and_windows_unavailable_errors_remain_visible(self):
        targets = [resources.ResourceTarget("node-0", "worker", self.process(14))]
        cases = (("Darwin", ValueError("invalid process metrics row")), ("Windows", FileNotFoundError("ps")))
        for system, error in cases:
            with (self.subTest(system=system), patch.object(resources.platform, "system", return_value=system),
                  patch.object(resources, "_ps_process_records", side_effect=error),
                  patch("darwin_process_metrics.process_records") as native):
                with self.assertRaises(type(error)) as caught:
                    resources.process_metrics(targets)
                self.assertIs(caught.exception, error)
                native.assert_not_called()

    def test_etcd_probe_keeps_only_storage_and_process_series(self):
        body = (
            b"# HELP etcd_disk_wal_fsync_duration_seconds duration\n"
            b'etcd_disk_wal_fsync_duration_seconds_bucket{le="+Inf"} 19\n'
            b"etcd_disk_wal_fsync_duration_seconds_sum 1.9e-4\n"
            b"etcd_disk_wal_fsync_duration_seconds_count 19\n"
            b"etcd_server_proposals_pending 0\n"
            b"etcd_mvcc_put_total 12000\n"
            b"private_or_large_metric 22\n"
        )
        reply = SimpleNamespace(status=200)
        reply.read = lambda limit: body

        @contextmanager
        def response():
            yield reply

        with patch.object(resources, "urlopen", return_value=response()) as fetch:
            got = resources.fetch_etcd_metrics("http://127.0.0.1:1")
        self.assertEqual(got["series"]["etcd_disk_wal_fsync_duration_seconds_sum"], "1.9e-4")
        self.assertEqual(got["series"]["etcd_mvcc_put_total"], "12000")
        self.assertNotIn("private_or_large_metric", got["series"])
        self.assertEqual(got["response_bytes"], len(body))
        fetch.assert_called_once_with("http://127.0.0.1:1/metrics", timeout=resources._PROBE_TIMEOUT)
        with self.assertRaisesRegex(ValueError, "invalid selected etcd metric"):
            resources.selected_etcd_metrics(b"etcd_server_proposals_pending 0\netcd_server_proposals_pending 1")

    def test_capture_waits_for_marker_and_has_a_fixed_memory_budget(self):
        target = resources.ResourceTarget("capacity-0", "etcd", self.process(14), "http://127.0.0.1:1")
        capture = resources.ResourceCapture({"etcd": 1000}, (target,))
        stop = Event()

        def fetch(_endpoint):
            self.assertEqual(capture.marker_ns, 17)
            stop.set()
            return {"series": {"etcd_server_is_leader": "1"}}

        with patch.object(resources, "wait_for_workload_start", return_value=17), patch.object(resources, "fetch_etcd_metrics", fetch):
            resources._collect(capture, Path("marker"), stop)
        self.assertEqual(len(capture.samples), 1)
        with patch.object(resources, "_EVIDENCE_BYTES", 0):
            capture.save({"large": "payload"})
        self.assertTrue(capture.exhausted)
        self.assertEqual(len(capture.samples), 1)

    def test_evidence_excludes_preparation_and_crossing_window_samples(self):
        with TemporaryDirectory() as tmp, patch.dict(os.environ, {"GOMAXPROCS": "4"}):
            root = Path(tmp)
            targets = (
                resources.ResourceTarget("capacity-0", "etcd", self.process(14)),
                resources.ResourceTarget("node-0", "worker", self.process(81)),
            )
            capture = resources.ResourceCapture({"etcd": 1000, "process": 2000}, targets, marker_ns=100)
            for start, end in ((99, 100), (100, 101), (192, 200), (199, 201)):
                capture.save({"kind": "etcd", "name": "capacity-0", "started_unix_ns": start, "ended_unix_ns": end})
            capture.save({"kind": "process", "error": "probe timed out", "started_unix_ns": 101, "ended_unix_ns": 150})
            report = {"workload_started_unix_ns": 100, "workload_ended_unix_ns": 200, "workload": {"elapsed_ns": 100}}
            resources.write_resource_observation(root, capture, report, "mmo", self.args())
            result = json.loads((root / "resource-observation.json").read_text())
            self.assertEqual((result["status"], result["profile"], result["profiled_worker"]), ("partial", "mmo", None))
            self.assertEqual((result["received"], result["in_window"], result["in_window_errors"]), (5, 3, 1))
            self.assertEqual(result["coverage"], {"etcd": {"capacity-0": 2}, "process": {"capacity-0": 0, "node-0": 0}})
            self.assertEqual(len((root / result["file"]).read_text().splitlines()), 3)

    def test_failed_observations_are_evidence_but_no_success_is_unavailable(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = resources.ResourceTarget("capacity-0", "etcd", self.process(14))
            capture = resources.ResourceCapture({"etcd": 1000}, (target,), marker_ns=100)
            capture.save({"kind": "etcd", "name": "capacity-0", "error": "probe timed out",
                          "started_unix_ns": 100, "ended_unix_ns": 200})
            report = {"workload_started_unix_ns": 100, "workload_ended_unix_ns": 200, "workload": {"elapsed_ns": 100}}
            resources.write_resource_observation(root, capture, report, "slg", self.args())
            result = json.loads((root / "resource-observation.json").read_text())
            self.assertEqual(result["status"], "unavailable")
            self.assertEqual(result["coverage"], {"etcd": {"capacity-0": 0}})
            self.assertIn("probe timed out", (root / result["file"]).read_text())

    def test_sampled_bot_timeout_allows_partial_report_and_remains_failure(self):
        for surviving in (False, True):
            with self.subTest(surviving=surviving):
                bot = Mock()
                timeout = subprocess.TimeoutExpired(["bot"], 180)
                tail = [subprocess.TimeoutExpired(["bot"], 5), -9] if surviving else [1]
                bot.wait.side_effect = [timeout, *tail]
                result, timed_out = capacity.wait_sampled_bot(bot, 180)
                self.assertTrue(timed_out)
                self.assertEqual(result, -9 if surviving else 1)
                expected = [call.wait(timeout=180), call.terminate(), call.wait(timeout=5)]
                if surviving:
                    expected += [call.kill(), call.wait()]
                self.assertEqual(bot.mock_calls, expected)

    def test_capacity_cases_propagate_selected_limits_and_share_workload_marker(self):
        invocations, observations = [], []

        class Bot:
            pid = 91

            def __init__(self, command, **kwargs):
                invocations.append((command, kwargs["env"]["GOMAXPROCS"]))
                kwargs["stdout"].write("{}\n")

            def wait(self, **_kwargs):
                return 0

            def __enter__(self):
                return self

            def __exit__(self, *_exc):
                return False

        @contextmanager
        def worker(_command, _log, *, env):
            self.assertEqual(env["GOMAXPROCS"], "2")
            yield self.process(81)

        @contextmanager
        def sample(marker, targets, etcd_ms, process_ms):
            observations.append((marker, [process.name for process in targets], etcd_ms, process_ms))
            yield object()

        @contextmanager
        def profile(_worker, _address, _seconds, marker):
            yield marker

        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            argv = ["capacity", "--output", str(output), "--workers", "1", "--scenarios", "mmo", "slg",
                    "--worker-gomaxprocs", "2", "--bot-gomaxprocs", "3", "--etcd-sample-ms", "2000",
                    "--process-sample-ms", "1000", "--profile-worker", "0",
                    "--batch-aoi", "--slg-retained-observation"]
            with (patch("sys.argv", argv), patch.object(capacity.shutil, "which", return_value="etcd"),
                  patch.object(capacity.subprocess, "run"), patch.object(capacity.subprocess, "Popen", Bot),
                  patch.object(capacity, "addresses", return_value=["127.0.0.1:1000"] * 4),
                  patch.object(capacity, "start_etcd", return_value=["http://127.0.0.1:1000"]),
                  patch.object(capacity, "process", worker), patch.object(capacity, "wait_ready"),
                  patch.object(capacity, "sample_metrics"), patch.object(capacity, "collect_resources", sample),
                  patch.object(capacity, "capture_worker_cpu", profile),
                  patch.object(capacity, "write_worker_profile", return_value=None),
                  patch.object(capacity, "write_resource_observation") as observe, redirect_stdout(StringIO())):
                capacity.main()
            for i, (command, limit) in enumerate(invocations):
                self.assertEqual(limit, "3")
                self.assertEqual(command.count("-workload-start-file"), 1)
                self.assertEqual("-slg-retained-observation" in command, i == 1)
                self.assertEqual(str(observations[i][0]), command[command.index("-workload-start-file")+1])
                self.assertEqual(observations[i][1:], (["node-0", "bot"], 2000, 1000))
            self.assertEqual([call.args[3] for call in observe.call_args_list], ["mmo", "slg"])
            self.assertEqual({path.name for path in output.iterdir()}, {"mmo-1", "slg-1"})

    @staticmethod
    def process(pid, exit_code=None):
        return SimpleNamespace(pid=pid, poll=lambda: exit_code)

    @staticmethod
    def args():
        return SimpleNamespace(worker_gomaxprocs=2, etcd_gomaxprocs=3, bot_gomaxprocs=None, profile_worker=None)


if __name__ == "__main__":
    unittest.main()
