from argparse import Namespace
from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity


class CapacityWorkCacheTests(unittest.TestCase):
    def test_event_marker_mode_applies_only_to_slg(self):
        args = Namespace(world_size=64, chunk_size=16, tick_hz=20, event_work_marker_delta=True)
        self.assertIs(capacity.mesh_config(2, "slg", args)["event_work_marker_delta"], True)
        self.assertNotIn("event_work_marker_departures", capacity.mesh_config(2, "slg", args))
        args.event_work_marker_departures = True
        self.assertIs(capacity.mesh_config(2, "slg", args)["event_work_marker_departures"], True)
        self.assertNotIn("event_work_marker_delta", capacity.mesh_config(2, "mmo", args))
        self.assertNotIn("event_work_marker_departures", capacity.mesh_config(2, "mmo", args))

    def test_anchored_plans_are_slg_only_and_opt_in(self):
        args = Namespace(world_size=64, chunk_size=16, tick_hz=20)
        self.assertNotIn("event_anchored_plans", capacity.mesh_config(2, "slg", args))
        args.event_anchored_plans = True
        self.assertIs(capacity.mesh_config(2, "slg", args)["event_anchored_plans"], True)
        self.assertNotIn("event_anchored_plans", capacity.mesh_config(2, "mmo", args))

        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            args = ["capacity", "--output", str(output), "--scenarios", "mmo", "--event-anchored-plans"]
            stderr = StringIO()
            with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                capacity.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn("--event-anchored-plans requires an SLG scenario", stderr.getvalue())
            self.assertFalse(output.exists())

    def test_work_cache_ceiling_is_opt_in(self):
        args = Namespace(world_size=64, chunk_size=16, tick_hz=20)
        self.assertNotIn("work_cache_rows", capacity.mesh_config(2, "slg", args))
        args.work_cache_rows = 0
        self.assertNotIn("work_cache_rows", capacity.mesh_config(2, "slg", args))
        for rows in (16384, 16385, 32768, 32769, 65536, 131072):
            with self.subTest(rows=rows):
                args.work_cache_rows = rows
                self.assertEqual(capacity.mesh_config(2, "mmo", args)["work_cache_rows"], rows)

    def test_cli_rejects_unsupported_option_before_launch(self):
        for rows, options in (
            (16384, []),
            (131072, []),
            (131073, ["--revisioned-work-index"]),
            (-1, ["--revisioned-work-index"]),
        ):
            with self.subTest(rows=rows, options=options), TemporaryDirectory() as tmp:
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--work-cache-rows", str(rows), *options]
                stderr = StringIO()
                with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                    capacity.main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn("--work-cache-rows must be zero", stderr.getvalue())
                self.assertFalse(output.exists())
