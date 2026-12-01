from contextlib import redirect_stderr
from io import StringIO
from pathlib import Path, PureWindowsPath
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity
import capacity_windows_native as native


class AcknowledgedMotionPages(unittest.TestCase):
    def test_only_the_acknowledged_page_switch_differs(self):
        root = PureWindowsPath("C:/Users/Example/AppData/Local/Temp/isolated")
        for name in ("smoke", "formal-10k"):
            with self.subTest(mode=name):
                arm_name, original = native.plan(name, root)
                candidate_name, treatment = native.plan(name + "-ack-page-reuse", root)
                self.assertEqual(arm_name, candidate_name)
                self.assertEqual({**original, "argv": original["argv"] + ["--sticky-motion-ack-page-reuse"]},
                                 treatment)

    def test_acknowledged_page_setting_is_opt_in(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for name, expected in (("formal-10k", False), ("formal-10k-ack-page-reuse", True)):
                with self.subTest(mode=name):
                    _, arm = native.plan(name, root/name)
                    cmd = arm["argv"]
                    Path(cmd[cmd.index("--etcd-wal-root")+1]).mkdir(parents=True)
                    binaries = dict.fromkeys(("etcd", "worldd", "bot"), __file__)
                    with patch.object(capacity, "run_case") as run:
                        capacity.main(cmd, prebuilt_binaries=binaries)
                    args, scenario, workers, _ = run.call_args.args
                    settings = capacity.mesh_config(workers, scenario, args)
                    self.assertIs(settings.get("sticky_motion_ack_page_reuse", False), expected)
                    report = capacity.motion_page_report(args, settings)
                    self.assertIs(report.get("sticky_motion_ack_page_reuse", False), expected)
                    if expected:
                        invalid = [part for part in cmd if part not in (
                            "--sticky-motion-guard-reuse", "--sticky-motion-scalar-cold-inventory")]
                        with redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit):
                            capacity.main(invalid, prebuilt_binaries=binaries)
                        self.assertIn("requires guarded reuse and roster stamps", stderr.getvalue())
