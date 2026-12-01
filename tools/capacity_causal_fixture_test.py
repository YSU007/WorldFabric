from collections import deque
from contextlib import ExitStack, nullcontext
from io import StringIO
import json
from pathlib import Path, PureWindowsPath
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import capacity_native_split as split
import capacity_windows_native as windows
import split_bot


class CausalMacBotWireTest(unittest.TestCase):
    def test_mac_responds_to_live_cut_and_drains_only_the_late_unproven_request(self):
        with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
            root = Path(temp)
            ports = split.Ports(tuple(range(32000, 32000 + split.PORT_COUNT)), "mac-six", True, True, True)
            group = split.MacWorkers(ports, root, root / "worldd", stack, root, mac_bot_causal_clock=True)
            _, arm = windows.plan("smoke-t-edges", root, worker_group=True, persistent_samplers=True)
            argv = split_bot.fixed_bot_args(arm["argv"], ports.worlds())
            bot_start = {"argv": argv, "timeout": 90, "process_sample_ms": 2000, "causal_clock": True}
            child = SimpleNamespace(pid=88, poll=lambda: 0)
            marker_ns = time.time_ns()

            def probe(phase, seq):
                return {"kind": "bot-causal-probe", "phase": phase, "seq": seq}

            wire = deque([bot_start, *(probe("before", seq) for seq in range(5)), {"kind": "bot-go"},
                          probe("cut", 1), {"kind": "bot-causal-finish"}])
            mailbox = SimpleNamespace(receive=lambda *_args, **_kwargs: wire.popleft(), poll=lambda: probe("cut", 0))

            def capture(command, *, stdout, stderr, **_options):
                marker = Path(command[command.index("-workload-start-file") + 1])
                marker.write_bytes(f"{marker_ns}\n".encode("ascii"))
                stdout.write(json.dumps({"workload_started_unix_ns": marker_ns}).encode())
                stderr.write(b"test raw stderr\n")
                return child

            def wait(process, timeout, *, check, check_interval):
                self.assertEqual((process, timeout, check_interval), (child, 90, 0.05))
                check()
                return 0, False

            channel = StringIO()
            binary = root / "bot"
            binary.write_bytes(b"fixture")
            with (patch.object(split.subprocess, "Popen", side_effect=capture) as popen,
                  patch.object(split, "collect_resources", return_value=nullcontext(object())),
                  patch.object(split, "write_resource_observation"),
                  patch.object(split.capacity, "wait_sampled_bot", side_effect=wait)):
                group.run_bot(binary, "smoke-t-edges", mailbox, channel, lambda: None)
                popen.assert_called_once()
            self.assertFalse(wire)
            observed = [json.loads(line.removeprefix(split.FRAME)) for line in channel.getvalue().splitlines()]
            self.assertEqual([frame["seq"] for frame in observed if frame.get("phase") == "cut"], [0])
            self.assertEqual(group.bot["receipt"]["marker_unix_ns"], marker_ns)
            self.assertEqual(len(group.bot["causal_clock"]["cut"]), 1)
            self.assertIsNotNone(group.bot["causal_clock"]["result_notice"])

    def test_windows_uses_local_marker_and_keeps_untouched_mac_artifacts(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            mac, win = root / "mac", root / "win"
            mac.mkdir()
            win.mkdir()
            ports = split.Ports(tuple(range(32000, 32000 + split.PORT_COUNT)), "mac-six", True, True, True)
            _, arm = windows.plan("smoke-t-edges", PureWindowsPath("C:/temp/dwe-test"),
                                  worker_group=True, persistent_samplers=True)
            argv = split_bot.fixed_bot_args(arm["argv"], ports.worlds())
            marker = win / "marker"
            command = split_bot.local_command("win-unused", argv, win / "config", marker, ports.worlds())

            mac_start, win_start = 2_000_000_000_000, 1_999_719_000_000
            mac_mono, win_mono = 700_000_000_000, 100_000_000_000

            def mac_pair(delta):
                return [mac_mono + delta, mac_start + delta, mac_mono + delta + 10]

            report = {"workload_started_unix_ns": mac_start, "workload_ended_unix_ns": mac_start + 15_000_000_000,
                      "workload": {"elapsed_ns": 15_000_000_000}}
            report_bytes = json.dumps(report).encode() + b"\n"
            (mac / split_bot.ARTIFACTS[0]).write_bytes(report_bytes)
            (mac / split_bot.ARTIFACTS[1]).write_bytes(b"raw stderr\n")
            artifacts = split_bot.artifact_info(mac)
            receipt = {"pid": 84, "exit_code": 0, "timed_out": False, "argv": argv,
                       "marker_unix_ns": mac_start, "artifacts": artifacts}
            start = {"marker_unix_ns": mac_start, "mac_pair": mac_pair(10_000_000)}
            result_msg = {"kind": "bot-result", "bot": receipt, "mac_pair": mac_pair(15_010_000_000)}
            artifact_msgs = deque()
            split_bot.send_artifacts(mac, artifacts, lambda **message: artifact_msgs.append(message))
            channel = StringIO()

            def receive(kind, **options):
                if kind == "bot-clock-ready":
                    return {}
                if kind == "bot-window":
                    return start
                if kind in ("bot-causal-sample", ("bot-result", "bot-causal-sample")):
                    wire = json.loads(channel.getvalue().splitlines()[-1].removeprefix(split.FRAME))
                    phase, pos = wire["phase"], wire["seq"]
                    delay = -900_000_000 + pos * 20_000 if phase == "before" else (13_450 + pos * 600) * 1_000_000
                    return {"kind": "bot-causal-sample", "phase": phase, "seq": pos, "mac": mac_pair(delay)}
                if kind == "bot-result":
                    return None if options.get("optional") else result_msg
                self.assertEqual(kind, "bot-artifact")
                return artifact_msgs.popleft()

            win_clock = [stamp for i in range(5) for stamp in
                         (win_mono - 1_000_000_000 + i * 20_000, win_mono - 1_000_000_000 + i * 20_000 + 10)]
            win_clock += [win_mono]
            for ahead in split.CAUSAL_CUT_ADVANCES_NS:
                sent = win_mono + 15_000_000_000 - ahead
                win_clock.extend((sent, sent + 20_000))
            win_clock += [win_mono + 15_020_000_000]
            group = split.WindowsWorkers(ports, SimpleNamespace(receive=receive), channel, mac_bot_causal_clock=True)
            result, log = StringIO(), StringIO()
            with (patch.object(split.time, "monotonic", return_value=90.0),
                  patch.object(split.time, "monotonic_ns", side_effect=win_clock),
                  patch.object(split.time, "time_ns", side_effect=(win_start, win_start + 15_020_000_000))):
                self.assertEqual(group.run_mac_bot(command, marker, 90, 2000, win, result, log), (0, False))
            group.validate_bot_clock()
            self.assertEqual(split_bot.read_marker(marker), win_start)
            self.assertEqual((win / split_bot.ARTIFACTS[0]).read_bytes(), report_bytes)
            self.assertEqual(group.bot["receipt"]["marker_unix_ns"], mac_start)
            self.assertEqual(group.sample_window.guaranteed, (win_mono, win_mono + 14_600_000_000))
            self.assertEqual(group.sample_window.possible, (win_mono - 999_920_000, win_mono + 15_020_000_000))
            self.assertTrue(channel.getvalue().splitlines()[-1].endswith('{"kind":"bot-causal-finish"}'))

    def test_result_can_cross_a_cut_without_fabricating_a_reply(self):
        output = StringIO()
        geometry = {"start_notice": {"win_mono_ns": 100_000_000_000}, "cut": []}
        result = {"kind": "bot-result"}
        with patch.object(split.time, "monotonic_ns", return_value=114_000_000_000):
            received = split.receive_causal_result(lambda _kind, **options: None if options else result,
                                                   output, geometry, 15_000_000_000)
        self.assertEqual(received, result)
        self.assertEqual(geometry["cut"], [])
        self.assertEqual(output.getvalue().count("bot-causal-probe"), 1)


if __name__ == "__main__":
    unittest.main()
