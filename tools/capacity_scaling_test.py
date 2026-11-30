import argparse
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity_scaling as scaling
import wal_media_experiment as wal


class CapacityScalingTest(unittest.TestCase):
    def plan(self):
        options = argparse.Namespace(workers=(1, 2, 4, 8), profiles=("mmo", "slg"),
                                     tick_hz=(10, 20, 30), mmo_seconds=120, slg_seconds=180,
                                     mmo_distribution="walk")
        return scaling.make_plan(options, wal)["arms"]

    def test_variation_is_limited_to_worker_count_at_each_offer(self):
        arms = self.plan()
        self.assertEqual(len(arms), 24)
        normalized = {}
        for arm in arms.values():
            argv = arm["argv"].copy()
            options = dict(zip(argv, argv[1:]))
            self.assertEqual(options["--etcd-members"], "3")
            self.assertEqual(options["--etcd-retention-seconds"], "30")
            self.assertEqual(options["--workers"], str(arm["workers"]))
            self.assertEqual(options["--tick-hz"], str(arm["tick_hz"]))
            self.assertEqual(options["--min-worker-tick-hz"], str(arm["tick_hz"] * 9 // 10))
            argv[argv.index("--workers") + 1] = "<worker-count>"
            key = arm["profile"], arm["tick_hz"]
            self.assertEqual(normalized.setdefault(key, argv), argv)

    def test_failed_capacity_arm_keeps_evidence_and_cleans_its_volumes(self):
        commands = []

        def check(argv, **_):
            commands.append(argv)
            if argv[:3] == ["docker", "volume", "create"]:
                return argv[-1]
            self.assertEqual(argv[:3], ["docker", "volume", "rm"])
            return "\n".join(argv[3:])

        manifest = self.plan()["mmo-20hz-2"]
        with TemporaryDirectory() as scratch:
            root = Path(scratch)
            evidence = root / "mmo"
            with patch.object(wal, "check", side_effect=check):
                with patch.object(scaling.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)):
                    scaling.run_arm(wal, root / "fixture", evidence, manifest["argv"])
            recorded = json.loads((evidence / "command.json").read_text())
            self.assertEqual(recorded[recorded.index("--network") + 1], "none")
            index = recorded.index("capacity")
            self.assertEqual(recorded[index + 1:], ["disk", *manifest["argv"]])
            self.assertEqual((evidence / "capacity.exit").read_text().strip(), "1")
            volumes = (evidence / "volumes-cleaned.txt").read_text().splitlines()
            token = recorded[recorded.index("--name") + 1]
            self.assertEqual(volumes, [token + "-data", token + "-wal"])
            self.assertEqual(commands[-1][3:], volumes)


if __name__ == "__main__":
    unittest.main()
