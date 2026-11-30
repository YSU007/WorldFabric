from pathlib import Path
import platform
import subprocess
import unittest

import capacity_native as native
from capacity_resources import ResourceTarget
from darwin_process_metrics import process_metrics


class NativeOfferTest(unittest.TestCase):
    def command(self):
        offer = [option for pair in native.EXPECTED.items() for option in pair]
        return ["docker", "run", "capacity", "disk-btrfs-nocow", "--output", "/evidence/capacity",
                "--etcd-wal-root", "/bench-wal", "--batch-aoi", *offer, "--sticky-motion-page-guards"]

    def test_reuses_all_arguments_except_two_storage_paths(self):
        reference = native.read_offer(self.command())
        output = Path("/private/tmp/isolated-capacity")
        actual = native.native_offer(reference, output)
        substitutions = {"--output": output / "capacity", "--etcd-wal-root": output / "wal-root"}
        self.assertEqual(len(actual), len(reference))
        for i, value in enumerate(reference):
            self.assertEqual(actual[i], str(substitutions.get(reference[i - 1], value)))

    def test_rejects_weakened_or_ambiguous_offer(self):
        for key, replacement in (("--min-worker-tick-hz", "17"), ("--duration", "120s"),
                                 ("--movers", "1000"), ("--etcd-retention-seconds", "0")):
            with self.subTest(key=key):
                command = self.command()
                command[command.index(key) + 1] = replacement
                with self.assertRaisesRegex(ValueError, key):
                    native.read_offer(command)
        with self.assertRaisesRegex(ValueError, "exactly one --workers"):
            native.read_offer([*self.command(), "--workers", "4"])

    @unittest.skipUnless(platform.system() == "Darwin", "requires Darwin's libproc")
    def test_samples_only_a_live_child_and_ignores_it_after_exit(self):
        with subprocess.Popen(["/bin/sleep", "5"]) as child:
            target = ResourceTarget("local-child", "bot", child)
            sample = process_metrics([target])
            self.assertEqual(sample["sample_source"], "darwin_libproc")
            self.assertEqual(sample["missing"], [])
            self.assertEqual(sample["processes"][0]["pid"], child.pid)
            self.assertGreaterEqual(sample["processes"][0]["cpu_time_ns"], 0)
            self.assertGreater(sample["processes"][0]["rss_bytes"], 0)
            child.terminate()
            child.wait(timeout=2)
            self.assertEqual(process_metrics([target])["missing"], ["local-child"])
