from contextlib import contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity


class CapacitySLGPolicyTests(unittest.TestCase):
    def test_bitmap_flag_reaches_only_the_slg_bot(self):
        @contextmanager
        def worker(_command, _log):
            yield object()

        for enabled in (False, True):
            with self.subTest(enabled=enabled), TemporaryDirectory() as tmp:
                commands = []
                output = Path(tmp) / "out"
                args = ["capacity", "--output", str(output), "--workers", "1", "--scenarios", "mmo", "slg"]
                if enabled:
                    args.append("--slg-chunk-coverage")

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

    def test_bitmap_flag_requires_an_slg_scenario(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / "out"
            args = ["capacity", "--output", str(output), "--scenarios", "mmo", "--slg-chunk-coverage"]
            stderr = StringIO()
            with patch("sys.argv", args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                capacity.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn("slg-chunk-coverage requires an SLG scenario", stderr.getvalue())
            self.assertFalse(output.exists())
