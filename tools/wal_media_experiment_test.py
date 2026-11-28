from pathlib import Path
from tempfile import TemporaryDirectory
import json
import sys
import unittest
from unittest.mock import patch

import wal_media_experiment


class WALMediaExperimentTests(unittest.TestCase):
    def test_capacity_command_forwards_only_explicit_budgets(self):
        for budgets in ({}, {"--fused-work-read-budget": "96", "--etcd-max-txn-ops": "256"}):
            with self.subTest(budgets=budgets), TemporaryDirectory() as temp:
                root = Path(temp)
                etcd, output = root / "etcd", root / "output"
                etcd.touch()
                flags = [token for pair in budgets.items() for token in pair]
                argv = ["wal_media_experiment.py", "--source", str(root), "--output", str(output),
                        "--etcd", str(etcd), "--mode", "durable-cross", *flags]
                with (patch.object(sys, "argv", argv),
                      patch.object(wal_media_experiment, "stage_fixture", return_value=root / "fixture"),
                      patch.object(wal_media_experiment, "check", side_effect=ValueError("stop before Docker")),
                      self.assertRaisesRegex(ValueError, "stop before Docker")):
                    wal_media_experiment.main()
                command = json.loads((output / "A1" / "command.json").read_text())
                self.assertIn("--fused-work-tick-read", command)
                for flag in ("--fused-work-read-budget", "--etcd-max-txn-ops"):
                    if flag in budgets:
                        self.assertEqual(command[command.index(flag) + 1], budgets[flag])
                    else:
                        self.assertNotIn(flag, command)
