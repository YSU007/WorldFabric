from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import wal_media_experiment as driver
from worker_cadence import _worker_metrics


class WideMotionCapacityTests(unittest.TestCase):
    def test_wal_pair_changes_only_transaction_widths(self):
        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            args_for_arm = []
            for arm, read, rows in (("control", 96, 94), ("wide", 192, 190)):
                root = Path(tmp) / arm
                root.mkdir()

                def docker_volume(command, **_):
                    return command[-1] if command[2] == "create" else "\n".join(command[3:])

                def docker_run(command, **_):
                    self.assertEqual(command, json.loads((root / "A1" / "command.json").read_text()))
                    args_for_arm.append(command[command.index("--output"):])
                    report = root / "A1" / "capacity" / "mmo-8" / "report.json"
                    report.parent.mkdir(parents=True)
                    report.write_text("{}")
                    return driver.subprocess.CompletedProcess(command, 1)

                with (patch.object(driver, "check", side_effect=docker_volume),
                      patch.object(driver.subprocess, "run", side_effect=docker_run)):
                    driver.run_case(root / "fixture", root, "A1", "durable-cross-10k",
                                    etcd_leader_read_preference=True, durable_motion_ack_velocity=True,
                                    fused_work_read_budget=read, durable_motion_batch_size=rows, etcd_max_txn_ops=256)
            control, wide = args_for_arm
            self.assertEqual(len(control), len(wide))
            diff = {control[i - 1]: (a, b) for i, (a, b) in enumerate(zip(control, wide)) if a != b}
            self.assertEqual(diff, {"--fused-work-read-budget": ("96", "192"),
                                    "--durable-motion-batch-size": ("94", "190")})
            self.assertEqual(control[control.index("--etcd-max-txn-ops") + 1], "256")
            self.assertEqual((Path(tmp) / "wide" / "A1" / "capacity.exit").read_text(), "1\n")

    def test_transaction_widths_are_attributed_to_actual_worker(self):
        data = (b"dwe_world_ticks_total 4\ndwe_world_tick_failures_total 0\n"
                b"dwe_world_fused_work_read_budget 192\ndwe_world_durable_motion_batch_size 190\n")
        self.assertEqual(_worker_metrics(data)["transaction_budgets"],
                         {"fused_read_operations": 192, "durable_motion_rows": 190})
