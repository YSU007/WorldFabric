import ctypes
import errno
from fractions import Fraction
import subprocess
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import capacity_resources as resources
import darwin_process_metrics as darwin


class DarwinProcessMetricsTest(unittest.TestCase):
    def test_ignores_pid_lookup_if_original_child_exits_before_return(self):
        sampler = darwin._ProcessSampler.__new__(darwin._ProcessSampler)
        sampler.read_usage = Mock(return_value=0)
        child = SimpleNamespace(pid=123, poll=Mock(side_effect=[None, 0]))
        self.assertIsNone(sampler.sample(child))
        sampler.read_usage.assert_called_once()

    def test_native_denial_is_an_error_and_esrch_is_a_missing_process(self):
        sampler = darwin._ProcessSampler.__new__(darwin._ProcessSampler)
        child = SimpleNamespace(pid=123, poll=lambda: None)

        def fail(error):
            def read(*_):
                ctypes.set_errno(error)
                return -1
            return read

        sampler.read_usage = fail(errno.ESRCH)
        self.assertIsNone(sampler.sample(child))
        sampler.read_usage = fail(errno.EPERM)
        with self.assertRaisesRegex(PermissionError, r"proc_pid_rusage\(123\)"):
            sampler.sample(child)

    @unittest.skipUnless(sys.platform == "darwin", "requires the Darwin libproc ABI")
    def test_owned_subprocess_counters_match_cpu_clock_with_real_fallback(self):
        script = """import time
start = time.process_time_ns()
while time.process_time_ns() - start < 20_000_000:
    pass
print(time.process_time_ns(), flush=True)
input()
"""
        with subprocess.Popen([sys.executable, "-I", "-S", "-B", "-c", script], stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, text=True) as child:
            target = resources.ResourceTarget("node-0", "worker", child)
            try:
                measured_inside = int(child.stdout.readline())
                with patch.object(resources, "_ps_process_records", side_effect=PermissionError(errno.EPERM, "ps")):
                    capture = resources.process_metrics([target])
                self.assertEqual(capture["sample_source"], darwin.SAMPLE_SOURCE)
                self.assertEqual(capture["missing"], [])
                record, = capture["processes"]
                self.assertEqual((record["name"], record["role"], record["pid"]), ("node-0", "worker", child.pid))
                self.assertGreater(record["rss_bytes"], 1 << 20)
                self.assertGreaterEqual(record["cpu_time_ns"], measured_inside - 2_000_000)
                self.assertLess(record["cpu_time_ns"], measured_inside + 40_000_000)

                sampler = darwin._ProcessSampler()
                raw = darwin._RUsageInfoV2()
                self.assertEqual(sampler.read_usage(child.pid, darwin._RUSAGE_INFO_V2, ctypes.byref(raw)), 0)
                cpu_ns = int(Fraction(raw.ri_user_time + raw.ri_system_time) * Fraction(sampler.numer, sampler.denom))
                self.assertGreaterEqual(cpu_ns, record["cpu_time_ns"])
                self.assertLessEqual(cpu_ns - record["cpu_time_ns"], 5_000_000)
            finally:
                child.stdin.write("\n")
                child.stdin.flush()
                child.wait(timeout=2)
            self.assertEqual(resources.process_metrics([target]), {"processes": [], "missing": ["node-0"]})


if __name__ == "__main__":
    unittest.main()
