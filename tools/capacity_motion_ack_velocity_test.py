from argparse import Namespace
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity
import wal_media_experiment as driver
from worker_cadence import _worker_metrics


OPTION = "--durable-motion-ack-velocity"
KEY = "durable_motion_ack_velocity"


class MotionAckVelocityCapacityTests(unittest.TestCase):
    def test_mesh_flag_is_opt_in_for_mmo(self):
        args = Namespace(world_size=64, chunk_size=16, tick_hz=20)
        self.assertNotIn(KEY, capacity.mesh_config(2, "mmo", args))
        args.durable_motion_ack_velocity = True
        self.assertIs(capacity.mesh_config(2, "mmo", args)[KEY], True)
        self.assertNotIn(KEY, capacity.mesh_config(2, "slg", args))

    def test_slg_only_rejected_before_launch(self):
        args = ["capacity", "--output", "/never-created", "--scenarios", "slg", OPTION]
        stderr = StringIO()
        with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            capacity.main()
        self.assertEqual(raised.exception.code, 2)
        self.assertIn("requires MMO with a durable authority store", stderr.getvalue())

    def test_wal_pair_changes_one_option(self):
        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            args_for_arm = []
            for on in (False, True):
                root = Path(tmp) / str(on)
                root.mkdir()

                def docker_volume(command, **_):
                    return command[-1] if command[2] == "create" else "\n".join(command[3:])

                def docker_run(command, **_):
                    expected = json.loads((root / "A1" / "command.json").read_text())
                    self.assertEqual(command, expected)
                    args_for_arm.append(command[command.index("--output"):])
                    report = root / "A1" / "capacity" / "mmo-8" / "report.json"
                    report.parent.mkdir(parents=True)
                    report.write_text("{}")
                    return driver.subprocess.CompletedProcess(command, 1)

                with (patch.object(driver, "check", side_effect=docker_volume),
                      patch.object(driver.subprocess, "run", side_effect=docker_run)):
                    driver.run_case(root / "fixture", root, "A1", "durable-cross-10k",
                                    etcd_leader_read_preference=True, durable_motion_ack_velocity=on)
            self.assertEqual(args_for_arm[1], [*args_for_arm[0], OPTION])

    def test_cadence_keeps_proof_outcomes_and_lock_duration(self):
        data = b"dwe_world_ticks_total 4\ndwe_world_tick_failures_total 0\n"
        self.assertNotIn("motion_ack_velocity", _worker_metrics(data))
        data += (b'dwe_world_motion_ack_velocity_total{outcome="hit"} 19\n'
                 b'dwe_world_motion_ack_velocity_total{outcome="compare_fallback"} 2\n'
                 b'dwe_world_guarded_velocity_lock_held_seconds_count{path="command"} 24\n'
                 b'dwe_world_guarded_velocity_lock_held_seconds_sum{path="command"} 0.048\n')
        parsed = _worker_metrics(data)
        self.assertEqual(parsed["motion_ack_velocity"], {"hit": 19, "compare_fallback": 2})
        self.assertEqual(parsed["guarded_velocity_lock_held"]["command"], {"count": 24, "sum_seconds": 0.048})
