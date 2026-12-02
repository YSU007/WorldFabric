from argparse import Namespace
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity


class CapacityHybridCadenceTests(unittest.TestCase):
    def test_mesh_config_accepts_older_namespaces_and_keeps_default(self):
        args = Namespace(world_size=64, chunk_size=16, tick_hz=20)
        for scenario in ("mmo", "slg"):
            self.assertNotIn("hybrid_event_interval", capacity.mesh_config(2, scenario, args))
        args.hybrid_event_ms = 17
        mmo = capacity.mesh_config(2, "mmo", args)
        self.assertEqual(mmo["hybrid_event_interval"], 17_000_000)
        self.assertNotIn("hybrid_coalesce_due", mmo)
        self.assertNotIn("hybrid_event_interval", capacity.mesh_config(2, "slg", args))

    def test_ns_conversion_fits_go_duration(self):
        limit = capacity.MAX_HYBRID_EVENT_MS
        self.assertEqual(limit, 9_223_372_036_854)
        nanos = capacity.hybrid_event_interval_ns(limit)
        self.assertEqual(nanos, 9_223_372_036_854_000_000)
        self.assertEqual(nanos.bit_length(), 63)
        self.assertEqual((nanos + 1_000_000).bit_length(), 64)
        for invalid in (limit + 1, -1, 0, 1.5):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                capacity.hybrid_event_interval_ns(invalid)

    def test_cli_applies_to_mmo_worker_and_report_in_mixed_run(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            settings = {}

            @contextmanager
            def worker(command, log):
                config = Path(command[command.index("-mesh") + 1])
                settings[log.parent.name] = json.loads(config.read_text())
                yield object()

            def run(command, **kwargs):
                if "stdout" in kwargs:
                    kwargs["stdout"].write('{"bot_result": "preserved"}\n')
                return capacity.subprocess.CompletedProcess(command, 0)

            args = ["capacity", "--output", str(output), "--workers", "1", "--scenarios", "mmo", "slg",
                    "--hybrid-event-ms", "17", "--hybrid-coalesce-due"]
            with (patch("sys.argv", args), patch.object(capacity.shutil, "which", return_value="etcd"),
                  patch.object(capacity, "addresses", return_value=[f"127.0.0.1:{9100+i}" for i in range(4)]),
                  patch.object(capacity, "start_etcd", return_value=["http://127.0.0.1:9100"]),
                  patch.object(capacity, "process", worker), patch.object(capacity, "wait_ready"),
                  patch.object(capacity, "sample_metrics"), patch.object(capacity.subprocess, "run", side_effect=run),
                  redirect_stdout(StringIO())):
                capacity.main()

            self.assertEqual(settings["mmo-1"]["simulation_mode"], "hybrid")
            self.assertEqual(settings["mmo-1"]["hybrid_event_interval"], 17_000_000)
            self.assertTrue(settings["mmo-1"]["hybrid_coalesce_due"])
            self.assertNotIn("hybrid_event_interval", settings["slg-1"])
            self.assertNotIn("hybrid_coalesce_due", settings["slg-1"])
            self.assertEqual(json.loads((output / "mmo-1" / "report.json").read_text()),
                             {"bot_result": "preserved", "hybrid_event_interval_ns": 17_000_000,
                              "hybrid_coalesce_due": True, "replica_spatial_index": False})
            self.assertEqual(json.loads((output / "slg-1" / "report.json").read_text()), {"bot_result": "preserved", "replica_spatial_index": False})

    def test_cli_rejects_slg_only_and_out_of_bounds_before_launch(self):
        for scenario, value, diagnostic in (
            ("slg", "17", "requires an MMO scenario"),
            ("mmo", "0", "must be an integer between"),
            ("mmo", str(capacity.MAX_HYBRID_EVENT_MS + 1), "must be an integer between"),
            ("mmo", "1.5", "invalid int value"),
        ):
            with self.subTest(scenario=scenario, value=value), TemporaryDirectory() as tmp:
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--scenarios", scenario, "--hybrid-event-ms", value]
                stderr = StringIO()
                with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                    capacity.main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn(diagnostic, stderr.getvalue())
                self.assertFalse(output.exists())

    def test_cli_requires_an_event_interval_for_coalescing(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            args = ["capacity", "--output", str(output), "--scenarios", "mmo", "--hybrid-coalesce-due"]
            stderr = StringIO()
            with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                capacity.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn("requires --hybrid-event-ms", stderr.getvalue())
            self.assertFalse(output.exists())
