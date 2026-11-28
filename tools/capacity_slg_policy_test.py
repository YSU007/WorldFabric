from contextlib import contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity


class CapacitySLGPolicyTests(unittest.TestCase):
    def test_cache_flags_reach_durable_slg_configuration_and_report(self):
        for timer, settled in ((False, False), (True, False), (True, True)):
            with self.subTest(timer=timer, settled=settled), TemporaryDirectory() as tmp:
                settings = []
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--workers", "1", "--scenarios", "slg",
                        "--revisioned-work-index", "--event-work-marker-delta"]
                if timer:
                    args.append("--event-timer-work-cache")
                if settled:
                    args.append("--event-settled-work-cache")

                @contextmanager
                def worker(command, _log):
                    settings.append(json.loads(Path(command[command.index("-mesh") + 1]).read_text()))
                    yield object()

                def run(command, **kwargs):
                    if "stdout" in kwargs:
                        kwargs["stdout"].write("{}\n")
                    return capacity.subprocess.CompletedProcess(command, 0)

                with (patch("sys.argv", args), patch.object(capacity.shutil, "which", return_value="etcd"),
                      patch.object(capacity, "addresses", return_value=[f"127.0.0.1:{9100+i}" for i in range(4)]),
                      patch.object(capacity, "start_etcd", return_value=["http://127.0.0.1:9100"]),
                      patch.object(capacity, "process", worker), patch.object(capacity, "wait_ready"),
                      patch.object(capacity, "sample_metrics"), patch.object(capacity.subprocess, "run", side_effect=run),
                      redirect_stdout(StringIO())):
                    capacity.main()

                self.assertEqual(len(settings), 1)
                self.assertIs(settings[0]["revisioned_work_index"], True)
                report = (output / "slg-1" / "report.json").read_text()
                if timer:
                    self.assertIs(settings[0]["event_timer_work_cache"], True)
                    expected = {"event_work_marker_delta": True, "event_timer_work_cache": True}
                    if settled:
                        self.assertIs(settings[0]["event_settled_work_cache"], True)
                        expected["event_settled_work_cache"] = True
                    else:
                        self.assertNotIn("event_settled_work_cache", settings[0])
                    self.assertEqual(json.loads(report), expected)
                else:
                    self.assertNotIn("event_timer_work_cache", settings[0])
                    self.assertNotIn("event_settled_work_cache", settings[0])
                    self.assertEqual(report, '{\n  "event_work_marker_delta": true\n}\n')

    def test_settled_cache_requires_timer_cache_before_starting(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            args = ["capacity", "--output", str(output), "--scenarios", "slg",
                    "--revisioned-work-index", "--event-work-marker-delta", "--event-settled-work-cache"]
            stderr = StringIO()
            with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                capacity.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn("--event-settled-work-cache requires --scenarios slg and --event-timer-work-cache", stderr.getvalue())
            self.assertFalse(output.exists())

    def test_timer_cache_rejects_missing_marker_delta_and_mixed_scenarios(self):
        for options in (("--scenarios", "slg"), ("--scenarios", "mmo", "slg", "--event-work-marker-delta")):
            with self.subTest(options=options), TemporaryDirectory() as tmp:
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--revisioned-work-index", "--event-timer-work-cache", *options]
                stderr = StringIO()
                with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                    capacity.main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn("--event-timer-work-cache requires --scenarios slg and --event-work-marker-delta", stderr.getvalue())
                self.assertFalse(output.exists())

    def test_flags_reach_only_the_slg_bot_and_worker(self):
        for enabled in (False, True):
            with self.subTest(enabled=enabled), TemporaryDirectory() as tmp:
                commands = []
                configs = []
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--workers", "1", "--scenarios", "mmo", "slg"]
                if enabled:
                    args.extend(("--slg-chunk-coverage", "--durable-event-timer-transfer",
                                 "--durable-event-timer-activation"))

                @contextmanager
                def worker(command, _log):
                    path = Path(command[command.index("-mesh") + 1])
                    configs.append(json.loads(path.read_text()))
                    self.assertIn("-store", command)
                    yield object()

                def run(command, **kwargs):
                    if "stdout" in kwargs:
                        commands.append(command)
                        kwargs["stdout"].write("{}\n")
                    return capacity.subprocess.CompletedProcess(command, 0)

                with (patch("sys.argv", args), patch.object(capacity.shutil, "which", return_value="etcd"),
                      patch.object(capacity, "addresses", return_value=[f"127.0.0.1:{9100+i}" for i in range(4)]),
                      patch.object(capacity, "start_etcd", return_value=["http://127.0.0.1:9100"]),
                      patch.object(capacity, "process", worker), patch.object(capacity, "wait_ready"),
                      patch.object(capacity, "sample_metrics"), patch.object(capacity.subprocess, "run", side_effect=run),
                      redirect_stdout(StringIO())):
                    capacity.main()

                self.assertEqual([cmd[cmd.index("-scenario")+1] for cmd in commands], ["mmo", "slg"])
                self.assertNotIn("-slg-chunk-coverage", commands[0])
                self.assertEqual("-slg-chunk-coverage" in commands[1], enabled)
                flag = "durable_event_timer_transfer"
                self.assertEqual([config["simulation_mode"] for config in configs], ["hybrid", "event"])
                self.assertNotIn(flag, configs[0])
                self.assertEqual(flag in configs[1], enabled)
                activation = "durable_event_timer_activation"
                self.assertNotIn(activation, configs[0])
                self.assertEqual(activation in configs[1], enabled)
                mmo = (output / "mmo-1" / "report.json").read_text()
                slg = (output / "slg-1" / "report.json").read_text()
                self.assertEqual(mmo, "{}\n")
                if enabled:
                    self.assertEqual(json.loads(slg), {flag: True, activation: True})
                else:
                    self.assertEqual(slg, "{}\n")

    def test_flags_require_an_slg_scenario(self):
        for flag in ("--slg-chunk-coverage", "--durable-event-timer-transfer"):
            with self.subTest(flag=flag), TemporaryDirectory() as tmp:
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--scenarios", "mmo", flag]
                stderr = StringIO()
                with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                    capacity.main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn(f"{flag[2:]} requires an SLG scenario", stderr.getvalue())
                self.assertFalse(output.exists())
