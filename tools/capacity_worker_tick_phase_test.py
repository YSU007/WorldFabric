from contextlib import contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity


class CapacityWorkerTickPhaseTests(unittest.TestCase):
    def test_cli_passes_configured_offsets_and_preserves_default_report(self):
        expected_stagger = [0, 10_869_565, 21_739_130, 32_608_695]
        for policy, offsets in ((None, None), ("aligned", [0] * 4), ("staggered", expected_stagger)):
            with self.subTest(policy=policy), TemporaryDirectory() as temp:
                output = Path(temp) / "output"
                commands = {}
                original = '{"bot_result":"preserved", "tick_interval_ns":43478261}\n'

                @contextmanager
                def worker(command, _):
                    node = command[command.index("-node") + 1]
                    settings = json.loads(Path(command[command.index("-mesh") + 1]).read_text())
                    self.assertEqual(settings["simulation_mode"], "hybrid")
                    self.assertEqual(settings["tick_interval"], 43_478_261)
                    self.assertNotIn("hybrid_event_interval", settings)
                    commands[node] = command
                    yield object()

                def run(command, **kwargs):
                    if "stdout" in kwargs:
                        kwargs["stdout"].write(original)
                    return capacity.subprocess.CompletedProcess(command, 0)

                args = ["capacity", "--output", str(output), "--workers", "4",
                        "--scenarios", "mmo", "--tick-hz", "23"]
                if policy is not None:
                    args.extend(("--worker-tick-phase", policy))
                with (patch("sys.argv", args), patch.object(capacity.shutil, "which", return_value="etcd"),
                      patch.object(capacity, "addresses", return_value=[f"127.0.0.1:{9100+i}" for i in range(10)]),
                      patch.object(capacity, "start_etcd", return_value=["http://127.0.0.1:9100"]),
                      patch.object(capacity, "process", worker), patch.object(capacity, "wait_ready"),
                      patch.object(capacity, "sample_metrics"), patch.object(capacity.subprocess, "run", side_effect=run),
                      redirect_stdout(StringIO())):
                    capacity.main()

                report = (output / "mmo-4" / "report.json").read_text()
                self.assertEqual(set(commands), {f"node-{i}" for i in range(4)})
                if offsets is None:
                    self.assertTrue(all("-tick-phase-offset" not in command for command in commands.values()))
                    self.assertEqual(report, original)
                else:
                    configured = {f"node-{i}": value for i, value in enumerate(offsets)}
                    for node, command in commands.items():
                        self.assertEqual(command.count("-tick-phase-offset"), 1)
                        self.assertEqual(command[command.index("-tick-phase-offset") + 1], f"{configured[node]}ns")
                    self.assertEqual(json.loads(report), {
                        **json.loads(original), "worker_tick_phase": policy,
                        "configured_worker_tick_phase_offsets_ns": configured,
                    })

    def test_cli_rejects_slg_and_independent_hybrid_before_launch(self):
        for scenario_flags in ([], ["--scenarios", "slg"], ["--scenarios", "mmo", "slg"],
                               ["--scenarios", "mmo", "--hybrid-event-ms", "17"]):
            with self.subTest(flags=scenario_flags), TemporaryDirectory() as temp:
                output = Path(temp) / "output"
                args = ["capacity", "--output", str(output), "--worker-tick-phase", "aligned", *scenario_flags]
                stderr = StringIO()
                with (patch("sys.argv", args), patch.object(capacity.shutil, "which") as check_etcd,
                      redirect_stderr(stderr), self.assertRaises(SystemExit) as rejected):
                    capacity.main()
                self.assertEqual(rejected.exception.code, 2)
                self.assertIn("requires MMO only with no independent Hybrid event interval", stderr.getvalue())
                self.assertFalse(output.exists())
                check_etcd.assert_not_called()


if __name__ == "__main__":
    unittest.main()
