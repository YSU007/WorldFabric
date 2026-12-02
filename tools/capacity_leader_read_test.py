from contextlib import contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity
import wal_media_experiment as driver
from worker_cadence import _worker_metrics


OPTION = "--etcd-leader-read-preference"
KEY = "etcd_leader_read_preference"
WRITE_OPTION = "--etcd-leader-write-preference"
WRITE_KEY = "etcd_leader_write_preference"


class CapacityLeaderReadTests(unittest.TestCase):
    def test_cli_selects_mmo_and_slg_workers_and_records_choice(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            configs = {}
            voters = ["http://127.0.0.1:9100", "http://127.0.0.1:9101", "http://127.0.0.1:9102"]

            @contextmanager
            def worker(command, log):
                config = Path(command[command.index("-mesh") + 1])
                configs[log.parent.name] = json.loads(config.read_text())
                yield object()

            def run(command, **kwargs):
                if "stdout" in kwargs:
                    kwargs["stdout"].write('{"bot_result": "preserved"}\n')
                return capacity.subprocess.CompletedProcess(command, 0)

            args = ["capacity", "--output", str(output), "--workers", "1", "--scenarios", "mmo", "slg",
                    "--etcd-members", "3", OPTION, WRITE_OPTION]
            with (patch("sys.argv", args), patch.object(capacity.shutil, "which", return_value="etcd"),
                  patch.object(capacity, "addresses", return_value=[f"127.0.0.1:{9100+i}" for i in range(8)]),
                  patch.object(capacity, "start_etcd", return_value=voters),
                  patch.object(capacity, "process", worker), patch.object(capacity, "wait_ready"),
                  patch.object(capacity, "sample_metrics"), patch.object(capacity.subprocess, "run", side_effect=run),
                  redirect_stdout(StringIO())):
                capacity.main()

            for case in ("mmo-1", "slg-1"):
                self.assertEqual(configs[case]["store_endpoints"], voters)
                self.assertIs(configs[case][KEY], True)
                self.assertIs(configs[case][WRITE_KEY], True)
                self.assertEqual(json.loads((output / case / "report.json").read_text()),
                                 {"bot_result": "preserved", KEY: True, WRITE_KEY: True, "replica_spatial_index": False})

    def test_cli_rejects_wrong_voter_count_and_write_without_read_before_launch(self):
        for scenario, voters, option, message in (("mmo", "1", OPTION, "requires exactly three etcd voters"),
                                                  ("slg", "1", OPTION, "requires exactly three etcd voters"),
                                                  ("slg", "3", WRITE_OPTION, f"requires {OPTION}")):
            with self.subTest(scenario=scenario, voters=voters, option=option), TemporaryDirectory() as tmp:
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--scenarios", scenario, "--etcd-members", voters, option]
                stderr = StringIO()
                with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                    capacity.main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn(message, stderr.getvalue())
                self.assertFalse(output.exists())

    def test_wal_10k_pair_stages_the_exact_single_option_difference(self):
        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            root = Path(tmp)
            args_for_arm = []
            for enable in (False, True):
                arm = root / str(enable)
                arm.mkdir()

                def docker_volume(command, **_):
                    return command[-1] if command[2] == "create" else "\n".join(command[3:])

                def docker_run(command, **_):
                    expected = json.loads((arm / "A1" / "command.json").read_text())
                    self.assertEqual(command, expected)
                    args_for_arm.append(command[command.index("--output"):])
                    report = arm / "A1" / "capacity" / "mmo-8" / "report.json"
                    report.parent.mkdir(parents=True)
                    report.write_text("{}")
                    return driver.subprocess.CompletedProcess(command, 1)

                with (patch.object(driver, "check", side_effect=docker_volume),
                      patch.object(driver.subprocess, "run", side_effect=docker_run)):
                    driver.run_case(root / "fixture", arm, "A1", "durable-cross-10k", retention_seconds=60,
                                    quota_backend_bytes=6 << 30, etcd_leader_read_preference=enable)
            self.assertEqual(args_for_arm[1], [*args_for_arm[0], OPTION])
            self.assertEqual(args_for_arm[0][args_for_arm[0].index("--entities") + 1], "10000")
            self.assertEqual(args_for_arm[0][args_for_arm[0].index("--etcd-members") + 1], "3")

    def test_worker_metric_distinguishes_absent_and_inactive(self):
        tick = b"dwe_world_ticks_total 4\ndwe_world_tick_failures_total 0\n"
        name = "etcd_leader_read_hint"
        self.assertNotIn(name, _worker_metrics(tick))
        for active in (0, 1):
            data = tick + f"dwe_world_etcd_leader_read_hint_active {active}\n".encode()
            self.assertEqual(_worker_metrics(data)[name], {"active": active})
        self.assertNotIn("etcd_leader_write_hint", _worker_metrics(tick))
        data = tick + (b"dwe_world_etcd_leader_write_hint_active 0\n"
                       b"dwe_world_etcd_leader_write_preference_enabled 1\n"
                       b"dwe_world_etcd_leader_preferred_write_acks_total 9007199254740993\n")
        self.assertEqual(_worker_metrics(data)["etcd_leader_write_hint"],
                         {"active": 0, "enabled": 1, "preferred_write_acks": 9_007_199_254_740_993})
