from contextlib import contextmanager, nullcontext
import json
from io import StringIO
from pathlib import Path, PureWindowsPath
import struct
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import capacity
import capacity_native_split as split
import capacity_windows_native as windows
import split_bot


def write_json(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")


class WindowsCapacityBotTests(unittest.TestCase):
    def test_windows_override_is_only_the_fixed_local_h_wal_native_kv_offer(self):
        mode = "formal-10k-t-edges"
        root = f"C:/Temp/dwe-native-mmo-{mode}-" + "a" * 32
        args = SimpleNamespace(mode=mode, windows_bot_guard_hints16k=True, wal_on_h=True, etcd_native_kv=True,
                               windows_output=root, windows_backend_root=None, windows_python="C:/bundle/python.exe",
                               windows_tool="C:/bundle/tools/capacity_native_split.py", windows_worldd="C:/bundle/worldd.exe",
                               windows_bot="C:/bundle/bot.exe", windows_etcd_zip="C:/bundle/etcd.zip")
        numbers = tuple(range(32000, 32000 + split.PORT_COUNT))
        ports = split.Ports(numbers, "mac-six", True, True)
        command = split.b64decode(split.windows_invocation(args, ports)[-1]).decode("utf-16-le")
        self.assertIn("'--windows-bot-guard-hints16k'", command)
        self.assertNotIn("'--mac-bot'", command)
        _, arm = windows.plan(mode, PureWindowsPath(root), worker_group=True, persistent_samplers=True,
                              wal_on_h=True, etcd_native_kv=True)
        self.assertEqual(arm["compaction_tuning"], {"batch_limit": 1500})
        self.assertNotIn("--etcd-compaction-sleep-ms", arm["argv"])
        argv = split_bot.fixed_bot_args(arm["argv"], ports.worlds())
        self.assertEqual({flag: argv[argv.index(flag) + 1] for flag in
                          ("-entities", "-movers", "-observers", "-parallelism", "-duration", "-round-interval")},
                         {"-entities": "100000", "-movers": "10000", "-observers": "10000", "-parallelism": "256",
                          "-duration": "600s", "-round-interval": "5s"})
        for flag, value in (("etcd_native_kv", False), ("compaction_sleep_5ms", True), ("mac_bot_guard_hints16k", True)):
            with self.subTest(flag=flag):
                with self.assertRaisesRegex(ValueError, "requires the persistent mac-six.*10 ms"):
                    split.windows_invocation(SimpleNamespace(**(vars(args) | {flag: value})), ports)
        for invalid in (split.Ports(numbers, "mac-six", True, True, True),
                        split.Ports(numbers, "mac-interior", True, True)):
            with self.assertRaisesRegex(ValueError, "requires the persistent mac-six.*10 ms"):
                split.windows_invocation(args, invalid)

    def test_pinned_local_process_keeps_exact_reports_pid_marker_and_native_gates(self):
        mode = "smoke-t-edges"
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            remote = PureWindowsPath("C:/Temp/dwe-native-mmo-" + mode + "-" + "c" * 32)
            name, arm = windows.plan(mode, remote, worker_group=True, persistent_samplers=True,
                                     wal_on_h=True, etcd_native_kv=True)
            argv = arm["argv"].copy()
            (root / name).mkdir()
            argv[argv.index("--output") + 1] = str(root / name / "capacity")
            wal_dir = root / "wal"
            wal_dir.mkdir()
            argv[argv.index("--etcd-wal-root") + 1] = str(wal_dir)
            ports = split.Ports(tuple(range(32000, 32000 + split.PORT_COUNT)), "mac-six", True, True)
            binaries = {role: root / "bin" / f"{role}.exe" for role in windows.BINARIES}
            binaries["bot"].parent.mkdir()
            start, end = 10_000_000_000, 25_000_000_000
            raw = {"os": "windows", "architecture": "amd64", "go_version": "go1.27.1", "gomaxprocs": 4,
                   "git_commit": windows.GUARD_HINTS16K_BOT_COMMIT, "git_modified": False,
                   "workload_started_unix_ns": start, "workload_ended_unix_ns": end}
            raw_bytes, raw_stderr = json.dumps(raw).encode() + b"\n", b"structured log\n"
            child = SimpleNamespace(pid=12345)
            channel = StringIO()
            win = split.WindowsWorkers(ports, SimpleNamespace(), channel, etcd_native_kv=True, windows_bot_guard_hints16k=True)
            evidence = []

            def launch_workers(config, _limit):
                win.config = config
                win.config_sha = windows.sha(config)

            @contextmanager
            def launch_bot(command, *, cwd, stdout, stderr, **_env):
                marker = Path(command[command.index("-workload-start-file") + 1])
                marker.write_bytes(f"{start}\n".encode("ascii"))
                settings = json.loads(Path(command[command.index("-mesh") + 1]).read_bytes())
                self.assertEqual(settings | {"etcd_native_kv": True}, json.loads(win.config.read_bytes()))
                stdout.write(raw_bytes)
                stderr.write(raw_stderr)
                yield child

            @contextmanager
            def sample(marker, targets, _etcd_ms, _process_ms, **_options):
                self.assertEqual(split_bot.read_marker(marker), start)
                evidence.extend({"name": target.name, "role": target.role, "pid": target.process.pid,
                                 "endpoint": target.endpoint} for target in targets)
                yield object()

            header = b"MZ" + bytes(58) + struct.pack("<I", 64)
            payload = ("go1.27.1\npath\tdistributed_world_engine/cmd/bot\n"
                       "build\tGOOS=windows\nbuild\tGOARCH=amd64\nbuild\tCGO_ENABLED=0\n"
                       "build\tGOAMD64=v1\nbuild\t-trimpath=true\n"
                       f"build\tvcs.revision={windows.GUARD_HINTS16K_BOT_COMMIT}\nbuild\tvcs.modified=false\n")
            binaries["bot"].write_bytes(header + b"PE\0\0\x64\x86" + payload.encode())
            for role in ("worldd", "etcd"):
                binaries[role].touch()
            digest = windows.sha(binaries["bot"])
            with (patch.object(windows, "WINDOWS_GUARD_HINTS16K_BOT_SHA256", digest),
                  patch.object(win, "launch_external", side_effect=launch_workers),
                  patch.object(win, "start", return_value=(child, False)),
                  patch.object(win, "capture") as capture,
                  patch.object(capacity, "start_etcd", return_value=["http://" + ports.store(i) for i in range(3)]),
                  patch.object(capacity, "wait_ready"), patch.object(capacity, "sample_metrics"),
                  patch.object(capacity, "collect_worker_ticks", return_value=nullcontext()),
                  patch.object(capacity, "collect_resources", side_effect=sample),
                  patch.object(capacity, "wait_sampled_bot", return_value=(0, False)),
                  patch.object(capacity, "write_resource_observation"),
                  patch.object(capacity, "summarize_bot_schedule", return_value={"failures": []}),
                  patch.object(capacity, "write_worker_cadence", return_value={}),
                  patch.object(capacity.subprocess, "Popen", side_effect=launch_bot) as popen):
                capacity.main(argv, prebuilt_binaries=binaries, worker_group=win)
                popen.assert_called_once()
                self.assertEqual([call.args[1] for call in capture.call_args_list], ["before", "after"])
                self.assertEqual(channel.getvalue(), "")
                case = root / name / "capacity/mmo-8"
                self.assertEqual((case / split_bot.ARTIFACTS[0]).read_bytes(), raw_bytes)
                self.assertEqual((case / split_bot.ARTIFACTS[1]).read_bytes(), raw_stderr)
                self.assertEqual(evidence, [{"name": "bot", "role": "bot", "pid": child.pid, "endpoint": None}])
                write_json(root / "build.json", {"commit": windows.COMMIT})
                resource = {"targets": evidence, "marker_unix_ns": start,
                            "workload_started_unix_ns": start, "workload_ended_unix_ns": end}
                write_json(case / "resource-observation.json", resource)
                mac_manifest = {"shared_config_sha256": win.config_sha, "windows_output": str(remote)}
                win_manifest = {"shared_config_sha256": win.config_sha, "ports": ports.numbers, "windows_bot": win.bot,
                                "capacity_exit": 0}

                def verify():
                    return split.verify_windows_hints16k_bot(root, mac_manifest, win_manifest, mode)

                self.assertEqual(verify()["pid"], child.pid)
                self.assertEqual(verify()["marker_unix_ns"], start)
                win.bot["receipt"]["exit_code"] = 1
                with self.assertRaisesRegex(ValueError, "exit status disagrees"):
                    verify()
                win.bot["receipt"]["exit_code"] = 0
                write_json(case / "resource-observation.json", resource | {"marker_unix_ns": start + 1})
                with self.assertRaisesRegex(ValueError, "actual local Bot PID and workload marker"):
                    verify()
                write_json(case / "resource-observation.json", resource)
                evidence[0]["pid"] += 1
                write_json(case / "resource-observation.json", resource)
                with self.assertRaisesRegex(ValueError, "actual local Bot PID and workload marker"):
                    verify()
                (case / split_bot.ARTIFACTS[1]).write_bytes(b"changed\n")
                with self.assertRaisesRegex(ValueError, "raw report or stderr differs"):
                    verify()
                binaries["bot"].write_bytes(binaries["bot"].read_bytes() + b"x")
                with self.assertRaisesRegex(ValueError, "pinned 16K executable hash"):
                    verify()

    def test_split_verifier_preserves_native_gate_and_requires_both_variant_manifest_flags(self):
        mode = "formal-10k-t-edges"
        flag = "windows_bot_guard_hints16k"
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            mac, win = root / "mac", root / "win"
            mac.mkdir()
            win.mkdir()
            for index in split.WORKER_PLACEMENTS["mac-six"][0]:
                for phase in ("before", "after"):
                    (mac / f"worker-{index}-{phase}.prom").touch()
            output = root / "verified.json"
            ports = tuple(range(32000, 32000 + split.PORT_COUNT))
            observed = {"worker": {"fresh": 0, "reused": 8}, "etcd": {"fresh": 3, "reused": 3}}
            left = {"mode": mode, "windows_backend_split": False, "wal_on_h": True, "etcd_native_kv": True,
                    "windows_output": "C:/Temp/dwe-native-mmo-" + mode + "-" + "d" * 32,
                    "persistent_samplers": True, "ports": ports, "sampler_connections": observed, flag: True}
            right = {"mode": mode, "persistent_samplers": True, "sampler_connections": observed,
                     flag: True, "windows_bot": {}}
            write_json(mac / split.MAC_MANIFEST, left)
            write_json(win / split.WINDOWS_MANIFEST, right)
            args = SimpleNamespace(mode=mode, worker_placement="mac-six", persistent_samplers=True,
                                   mac_evidence=mac, windows_evidence=win, output=output,
                                   wal_on_h=True, etcd_native_kv=True, **{flag: True})

            def gate(_mode, _root, report, **options):
                self.assertIs(options[flag], True)
                self.assertNotIn("mac_bot", options)
                write_json(report, {"passed": False, "issues": ["fixed Tick gate failed"],
                                    "sampler_connections": observed})
                return 1

            with (patch.object(split, "verify_placement", return_value={}),
                  patch.object(split, "verify_windows_hints16k_bot", return_value={}) as bot,
                  patch.object(split, "verify_mac_bot") as clock,
                  patch.object(windows, "verify", side_effect=gate)):
                self.assertEqual(split.verify(args), 1)
                self.assertEqual(split.wal.read(output)["issues"], ["fixed Tick gate failed"])
                clock.assert_not_called()
                bot.assert_called_once()
                output.unlink()
                del right[flag]
                write_json(win / split.WINDOWS_MANIFEST, right)
                self.assertEqual(split.verify(args), 1)
                self.assertIn("local launch evidence differs", split.wal.read(output)["issues"][0])


if __name__ == "__main__":
    unittest.main()
