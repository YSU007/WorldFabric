from collections import deque
from contextlib import ExitStack, contextmanager, nullcontext
from io import StringIO
import json
from pathlib import Path, PureWindowsPath
import struct
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import capacity
import capacity_native_split as split
import capacity_windows_native as windows
import split_bot


def capacity_ports(mac_bot=True):
    return split.Ports(tuple(range(32200, 32200 + split.PORT_COUNT)), "mac-six", True, True, mac_bot)


def message_stream(output):
    return [json.loads(line.removeprefix(split.FRAME)) for line in output.getvalue().splitlines()]


def clock_samples(anchor, *, all_wide=False):
    result = []
    for i in range(split_bot.CLOCK_PROBES):
        sent = anchor + i * 500_000_000
        received = sent + (300_000_000 if i == 0 or all_wide else 10 + i)
        result.append([sent, sent + 1, received])
    return result


class MacBotTests(unittest.TestCase):
    def test_clock_selection_requires_one_contained_interval_and_ordered_probes(self):
        samples = clock_samples(10_000_000_000, all_wide=True)
        self.assertIsNone(split_bot.clock_choice(samples))
        sent, mac, _ = samples[2]
        samples[2] = [sent, mac, mac + split_bot.MAX_CLOCK_SKEW_NS]
        self.assertEqual(split_bot.clock_choice(samples), 2)
        samples[2][2] += 1
        self.assertIsNone(split_bot.clock_choice(samples))
        samples[1], samples[2] = samples[2], samples[1]
        with self.assertRaisesRegex(ValueError, "arrived out of order"):
            split_bot.clock_choice(samples)

    def test_i_storage_requires_mac_bot_and_cannot_override_the_project_roots(self):
        root = PureWindowsPath("C:/Temp/dwe-native-mmo-formal-10k-t-edges-" + "a" * 32)
        args = SimpleNamespace(mode="formal-10k-t-edges", storage_on_i=True, windows_output=str(root),
                               windows_backend_root=None, windows_python="C:/bundle/python.exe",
                               windows_tool="C:/bundle/tools/capacity_native_split.py",
                               windows_worldd="C:/bundle/worldd.exe", windows_bot="C:/bundle/bot.exe",
                               windows_etcd_zip="C:/bundle/etcd.zip")
        command = split.windows_invocation(args, capacity_ports())
        decoded = split.b64decode(command[-1]).decode("utf-16-le")
        self.assertIn("'--mac-bot'", decoded)
        self.assertIn("'--storage-on-i'", decoded)
        self.assertNotIn("'--backend-root'", decoded)
        with self.assertRaisesRegex(ValueError, "requires the native Mac Bot"):
            split.windows_invocation(args, capacity_ports(mac_bot=False))
        args.windows_backend_root = "I:/dwe-native-mmo-backend-override"
        with self.assertRaisesRegex(ValueError, "derives its own backend root"):
            split.windows_invocation(args, capacity_ports())
        args.windows_backend_root = None
        args.wal_on_h = True
        with self.assertRaisesRegex(ValueError, "choose a single external WAL placement"):
            split.windows_invocation(args, capacity_ports())
        args.storage_on_i = False
        decoded = split.b64decode(split.windows_invocation(args, capacity_ports())[-1]).decode("utf-16-le")
        self.assertIn("'--wal-on-h'", decoded)
        self.assertNotIn("'--storage-on-i'", decoded)
        with self.assertRaisesRegex(ValueError, "requires the native Mac Bot"):
            split.windows_invocation(args, capacity_ports(mac_bot=False))
        args.etcd_native_kv = True
        decoded = split.b64decode(split.windows_invocation(args, capacity_ports())[-1]).decode("utf-16-le")
        self.assertIn("'--etcd-native-kv'", decoded)
        args.wal_on_h = False
        with self.assertRaisesRegex(ValueError, "requires the H-WAL T-edge"):
            split.windows_invocation(args, capacity_ports())

    def test_windows_capacity_dispatch_keeps_offer_and_does_not_spawn_a_local_bot(self):
        self.check_windows_capacity_dispatch(reject_clock=False)

    def test_clock_rejection_completes_after_and_writes_window_evidence(self):
        self.check_windows_capacity_dispatch(reject_clock=True)

    def check_windows_capacity_dispatch(self, *, reject_clock):
        ports = capacity_ports()
        for mode, timeout in (("smoke-t-edges", 90), ("formal-10k-t-edges", 3000)):
            with self.subTest(mode=mode), TemporaryDirectory() as temp:
                root = Path(temp)
                name, arm = windows.plan(mode, root, worker_group=True, persistent_samplers=True)
                (root / name / "wal-root").mkdir(parents=True)
                binaries = {role: root / role for role in windows.BINARIES}
                for executable in binaries.values():
                    executable.touch()
                sampled = []
                captured = []
                worker = SimpleNamespace(pid=101)
                old_start = split.WindowsWorkers.start

                class WindowsHarness(split.WindowsWorkers):
                    def start(self, services, index, command, log, environment):
                        patched = lambda *_args, **_kwargs: nullcontext(worker)
                        with patch.object(capacity, "process", side_effect=patched):
                            return old_start(self, services, index, command, log, environment)

                    def launch_external(self, *_args):
                        pass

                    def capture(self, _dest, phase):
                        captured.append(phase)

                    def run_mac_bot(self, command, marker, budget, period_ms, _dest, result, log):
                        self.test.assertEqual(split_bot.portable_args(command),
                                              split_bot.fixed_bot_args(arm["argv"], ports.worlds()))
                        self.test.assertEqual((budget, period_ms), (timeout, 2000))
                        self.test.assertEqual(sampled, [(marker, ["node-1", "node-6"])])
                        result.write(json.dumps({"workload": {"operations": {"input": {"attempts": 11, "errors": 7}}}}))
                        log.write("first input timeout")
                        return (0, False) if reject_clock else (1, True)

                    def validate_bot_clock(self):
                        self.test.assertEqual(captured, ["before", "after"])
                        self.test.assertTrue((root / name / "capacity/mmo-8/bot-schedule.json").is_file())
                        raise RuntimeError(f"{split_bot.CLOCK_ERROR} after workload")

                harness = WindowsHarness(ports, SimpleNamespace(), StringIO())
                harness.test = self

                @contextmanager
                def observe(marker, targets, _etcd_ms, _process_ms, **_options):
                    sampled.append((marker, [target.name for target in targets]))
                    yield object()

                with (patch.object(capacity, "start_etcd", return_value=["http://" + ports.store(i) for i in range(3)]),
                      patch.object(capacity, "wait_ready"), patch.object(capacity, "sample_metrics"),
                      patch.object(capacity, "collect_worker_ticks", return_value=nullcontext()),
                      patch.object(capacity, "collect_resources", side_effect=observe),
                      patch.object(capacity, "write_resource_observation"),
                      patch.object(capacity, "summarize_bot_schedule", return_value={"failures": []}),
                      patch.object(capacity, "write_worker_cadence", return_value={}),
                      patch.object(capacity.subprocess, "Popen") as windows_bot):
                    expected = "clock skew could not be bounded" if reject_clock else f"exceeded its {timeout}s process budget"
                    with self.assertRaisesRegex(SystemExit, expected):
                        capacity.main(arm["argv"], prebuilt_binaries=binaries, worker_group=harness)
                    windows_bot.assert_not_called()
                report = json.loads((root / name / "capacity/mmo-8/report.json").read_text())
                self.assertIs(report.get("bot_process_timed_out", False), not reject_clock)
                self.assertEqual(report["workload"]["operations"]["input"], {"attempts": 11, "errors": 7})

    def test_fixed_bot_receipt_and_chunked_raw_results_reach_windows(self):
        self.check_windows_bot_clock()

    def test_exhausted_post_clock_preserves_raw_report_and_fails_gate(self):
        self.check_windows_bot_clock(all_wide=True)

    def check_windows_bot_clock(self, *, all_wide=False):
        ports = capacity_ports()
        with TemporaryDirectory() as temp:
            base = Path(temp)
            mac, win = base / "mac", base / "win"
            mac.mkdir()
            win.mkdir()
            start = time.time_ns()
            report = json.dumps({"workload_started_unix_ns": start, "workload": {"errors": 17},
                                 "full_log": "x" * (split_bot.CHUNK_BYTES + 17)}).encode()
            stderr = b"Client.Timeout exceeded while awaiting headers\n"
            for path, contents in zip(split_bot.ARTIFACTS, (report, stderr), strict=True):
                (mac / path).write_bytes(contents)
            _, arm = windows.plan("smoke-t-edges", win, worker_group=True, persistent_samplers=True)
            argv = split_bot.fixed_bot_args(arm["argv"], ports.worlds())
            marker = win / "marker"
            command = split_bot.local_command("windows-unused-bot", argv, win / "config", marker, ports.worlds())
            self.assertEqual(split_bot.portable_args(command), argv)
            artifacts = split_bot.artifact_info(mac)
            receipt = {"pid": 81, "exit_code": 1, "timed_out": True, "argv": argv,
                       "marker_unix_ns": start, "artifacts": artifacts}
            messages = deque([{"kind": "bot-clock-ready"},
                              {"kind": "bot-window", "marker_unix_ns": start},
                              {"kind": "bot-result", "bot": receipt}])
            split_bot.send_artifacts(mac, artifacts, lambda **frame: messages.append(frame))
            subs = {"before": clock_samples(start - 3_000_000_000),
                    "after": clock_samples(start + 3_000_000_000, all_wide=all_wide)}
            readings = [stamp for sent, _, received in subs["before"] for stamp in (sent, received)]
            readings += [start + 20] + [stamp for sent, _, received in subs["after"] for stamp in (sent, received)]

            def receive(kind, **_options):
                if kind == "bot-clock-sample":
                    probe = message_stream(channel)[-1]
                    phase, i = probe["phase"], probe["index"]
                    return {"phase": phase, "index": i, "mac_unix_ns": subs[phase][i][1]}
                frame = messages.popleft()
                self.assertEqual(frame["kind"], kind)
                return frame

            channel, result, log = StringIO(), StringIO(), StringIO()
            group = split.WindowsWorkers(ports, SimpleNamespace(receive=receive), channel, etcd_native_kv=True)
            group.config = win / "config"
            group.config.write_bytes(b'{"client_token":"fixture-token","etcd_native_kv":true}')
            group.config_sha = windows.sha(group.config)
            open_path = Path.open

            def windows_open(path, mode="r", **kwargs):
                if path == marker and "b" not in mode:
                    kwargs["newline"] = "\r\n"
                return open_path(path, mode, **kwargs)

            with (patch.object(Path, "open", windows_open),
                  patch.object(split.time, "time_ns", side_effect=readings)):
                self.assertEqual(group.run_mac_bot(command, marker, 90, 2000, win, result, log), (1, True))
            self.assertEqual(marker.read_bytes(), f"{start}\n".encode("ascii"))
            self.assertEqual(result.getvalue(), report.decode())
            self.assertEqual(log.getvalue(), stderr.decode())
            self.assertEqual(group.bot["receipt"], receipt)
            self.assertEqual(group.bot["mesh_view"], {
                "shared_config_sha256": group.config_sha,
                "bot_config_sha256": split.file_digest(b'{"client_token":"fixture-token"}\n'),
                "removed_fields": ["etcd_native_kv"],
            })
            self.assertEqual(group.bot["clock_probes"], subs)
            self.assertEqual(group.bot["clock"], [subs["before"][1], None if all_wide else subs["after"][1]])
            self.assertFalse(messages)
            self.assertEqual([frame["kind"] for frame in message_stream(channel)],
                             ["bot-start", *(["bot-clock-probe"] * 5), "bot-go",
                              *(["bot-clock-probe"] * 5), "bot-clock-finish"])
            self.assertEqual(message_stream(channel)[-1]["clock_index"], None if all_wide else 1)
            if all_wide:
                with self.assertRaisesRegex(RuntimeError, "clock skew could not be bounded.*after workload"):
                    group.validate_bot_clock()
            else:
                group.validate_bot_clock()
            with self.assertRaisesRegex(ValueError, "does not match the fixed launch"):
                group.run_mac_bot(command, marker, 90, 2000, win, result, log)

    def test_mac_executes_one_local_bot_with_private_paths_and_preserves_exit(self):
        self.check_mac_bot_mesh(etcd_native_kv=False)

    def test_bdd_mac_bot_receives_private_view_without_the_worker_only_flag(self):
        self.check_mac_bot_mesh(etcd_native_kv=True)

    def check_mac_bot_mesh(self, *, etcd_native_kv):
        with TemporaryDirectory() as temp, ExitStack() as stack:
            base = Path(temp)
            ports = capacity_ports()
            group = split.MacWorkers(ports, base, base / "worldd", stack, base, etcd_native_kv=etcd_native_kv)
            bot_settings = {"world": "capacity", "secret": "fixture-secret", "client_token": "fixture-token",
                            "store_endpoints": ["http://127.0.0.1:32200"], "bounds": {"min": {"x": 0, "y": 0}}}
            shared = json.dumps({**bot_settings, **({"etcd_native_kv": True} if etcd_native_kv else {})}).encode()
            group.config.write_bytes(shared)
            group.config_sha = split.file_digest(shared)
            _, arm = windows.plan("smoke-t-edges", base, worker_group=True, persistent_samplers=True)
            argv = split_bot.fixed_bot_args(arm["argv"], ports.worlds())
            message = {"bot-start": {"argv": argv, "timeout": 90, "process_sample_ms": 2000},
                       "bot-go": {"clock_index": 1}, "bot-clock-finish": {"clock_index": 2}}
            probes = deque({"phase": phase, "index": index} for phase in ("before", "after")
                           for index in range(split_bot.CLOCK_PROBES))
            mailbox = SimpleNamespace(receive=lambda key, **_options:
                                      probes.popleft() if key == "bot-clock-probe" else message[key])
            (base / "bot").write_bytes(b"fixture")
            start = time.time_ns()
            markers = []

            @contextmanager
            def resources(marker, targets, etcd_ms, process_ms):
                self.assertEqual((etcd_ms, process_ms), (0, 2000))
                self.assertEqual([(target.name, target.role, target.process.pid) for target in targets],
                                 [("bot", "bot", 9001)])
                markers.append(marker)
                yield object()

            def launch(command, *, cwd, stdout, stderr, env):
                self.assertEqual(command[0], str(base / "bot"))
                self.assertEqual(split_bot.portable_args(command), argv)
                config = Path(command[command.index("-mesh")+1])
                self.assertEqual(config, base / "bot-mesh.json" if etcd_native_kv else group.config)
                self.assertEqual(json.loads(config.read_bytes()), bot_settings)
                if etcd_native_kv:
                    self.assertEqual(config.stat().st_mode & 0o777, 0o600)
                self.assertEqual(env["GOMAXPROCS"], "4")
                marker = Path(command[command.index("-workload-start-file")+1])
                marker.write_text(f"{start}\n")
                stdout.write(json.dumps({"workload_started_unix_ns": start, "workload": {"errors": 7}}).encode())
                stderr.write(b"input timeout\n")
                return SimpleNamespace(pid=9001, poll=lambda: 1)

            def wait(_child, timeout, *, check):
                self.assertEqual(timeout, 90)
                check()
                return 1, False

            channel = StringIO()
            with (patch.object(split.subprocess, "Popen", side_effect=launch) as popen,
                  patch.object(split, "collect_resources", side_effect=resources),
                  patch.object(capacity, "wait_sampled_bot", side_effect=wait),
                  patch.object(split, "write_resource_observation")):
                group.run_bot(base / "bot", "smoke-t-edges", mailbox, channel, lambda: None)
                popen.assert_called_once()
            self.assertEqual(markers, [base / "workload-start"])
            frames = message_stream(channel)
            self.assertEqual([msg["kind"] for msg in frames], ["bot-clock-ready", *(["bot-clock-sample"] * 5),
                                                               "bot-window", "bot-result", "bot-artifact", "bot-artifact",
                                                               *(["bot-clock-sample"] * 5)])
            self.assertEqual(frames[6]["marker_unix_ns"], start)
            self.assertEqual(group.bot["clock_probes"], {
                phase: [frame["mac_unix_ns"] for frame in frames if frame.get("phase") == phase]
                for phase in ("before", "after")})
            self.assertEqual(group.bot["clock"], [group.bot["clock_probes"]["before"][1],
                                                  group.bot["clock_probes"]["after"][2]])
            self.assertEqual(group.bot["receipt"]["exit_code"], 1)
            self.assertEqual(group.bot["receipt"]["pid"], 9001)
            self.assertEqual(group.config.read_bytes(), shared)
            if etcd_native_kv:
                self.assertEqual(group.bot["mesh_view"], {
                    "shared_config_sha256": group.config_sha, "bot_config_sha256": windows.sha(base / "bot-mesh.json"),
                    "removed_fields": ["etcd_native_kv"],
                })
                self.assertNotIn("fixture-token", json.dumps(group.bot))
                self.assertNotIn("fixture-secret", json.dumps(group.bot))
            else:
                self.assertNotIn("mesh_view", group.bot)
                self.assertFalse((base / "bot-mesh.json").exists())
            modified = argv.copy()
            modified[modified.index("-parallelism")+1] = "1"
            message["bot-start"]["argv"] = modified
            with patch.object(split.subprocess, "Popen") as denied:
                with self.assertRaisesRegex(ValueError, "argv differs from the fixed MMO offer"):
                    group.run_bot(base / "bot", "smoke-t-edges", mailbox, StringIO(), lambda: None)
                denied.assert_not_called()

    def test_mac_bot_verifier_catches_pid_and_report_mutation(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            mac, case = root / "mac", root / "case"
            mac.mkdir()
            case.mkdir()
            binary = mac / "bot"
            binary.write_bytes(struct.pack("<II", 0xFEEDFACF, 0x0100000C) +
                               ("go1.27.1\npath\tdistributed_world_engine/cmd/bot\n"
                                "build\tGOOS=darwin\nbuild\tGOARCH=arm64\nbuild\tCGO_ENABLED=0\n"
                                f"build\tvcs.revision={windows.COMMIT}\nbuild\tvcs.modified=false\n").encode())
            start, end = 10_000_000_000, 25_000_000_000
            raw = {"os": "darwin", "architecture": "arm64", "git_commit": windows.COMMIT, "git_modified": False,
                   "go_version": "go1.27.1", "gomaxprocs": 4, "workload_started_unix_ns": start,
                   "workload_ended_unix_ns": end, "workload": {"errors": 7}}
            for folder in (mac, case):
                (folder / split_bot.ARTIFACTS[0]).write_text(json.dumps(raw))
                (folder / split_bot.ARTIFACTS[1]).write_bytes(b"input timed out")
            (case / "report.json").write_text(json.dumps({**raw, "durable_sticky_ownership": True}))
            (case / "resource-observation.json").write_text(json.dumps({"marker_unix_ns": start}))
            process = {"name": "bot", "role": "bot", "pid": 90}
            evidence = {"status": "captured", "host": {"system": "Darwin", "machine": "arm64"},
                        "targets": [{**process, "endpoint": None}], "periods_ms": {"process": 2000},
                        "marker_unix_ns": start, "workload_started_unix_ns": start, "workload_ended_unix_ns": end,
                        "process_limits": {"bot": {"gomaxprocs": "4", "source": "override"}},
                        "coverage": {"process": {"bot": 2}}}
            (mac / "resource-observation.json").write_text(json.dumps(evidence))
            samples = [{"kind": "process", "started_unix_ns": at, "ended_unix_ns": at + 1,
                        "started_monotonic_ns": at, "ended_monotonic_ns": at + 1, "missing": [],
                        "processes": [{**process, "cpu_time_ns": 1, "rss_bytes": 1}]}
                       for at in (start, end - 2)]

            def write_samples():
                (mac / "resource-samples.jsonl").write_text("".join(json.dumps(row) + "\n" for row in samples))

            write_samples()
            _, arm = windows.plan("smoke-t-edges", mac, worker_group=True, persistent_samplers=True)
            ports = capacity_ports()
            receipt = {"argv": split_bot.fixed_bot_args(arm["argv"], ports.worlds()), "marker_unix_ns": start,
                       "pid": 90, "exit_code": 1, "timed_out": False, "artifacts": split_bot.artifact_info(mac)}
            probes = {"before": clock_samples(start - 3_000_000_000), "after": clock_samples(end + 20)}
            selected = [samples[1] for samples in probes.values()]
            clocks = [sample[1] for sample in selected]
            helper = windows.sha(Path(split_bot.__file__))
            left = {"ports": ports.numbers, "bot_tool_sha256": helper,
                    "phases": {"before": {"workers": {"node-0": {"pid": 91}}}},
                    "mac_bot": {"binary_sha256": windows.sha(binary), "receipt": receipt, "clock": clocks,
                                "clock_probes": {phase: [sample[1] for sample in rows] for phase, rows in probes.items()}}}
            right = {"bot_tool_sha256": helper,
                     "mac_bot": {"receipt": receipt, "clock": selected.copy(), "clock_probes": probes,
                                 "marker_relay_ns": start + 20}}

            def verify():
                return split.verify_mac_bot(mac, case, left, right, "smoke-t-edges")

            self.assertEqual(verify()["process_samples"], 2)
            self.assertEqual(verify()["exit_code"], 1)
            proof = {"shared_config_sha256": "a" * 64, "bot_config_sha256": "b" * 64, "removed_fields": ["etcd_native_kv"]}
            left["etcd_native_kv"] = True
            left["shared_config_sha256"] = right["shared_config_sha256"] = proof["shared_config_sha256"]
            left["mac_bot"]["mesh_view"] = proof
            right["mac_bot"]["mesh_view"] = {**proof, "bot_config_sha256": "c" * 64}
            with self.assertRaisesRegex(ValueError, "Bot mesh proof differs"):
                verify()
            right["mac_bot"]["mesh_view"] = proof.copy()
            self.assertEqual(verify()["mesh_view"], proof)
            samples[0]["processes"][0]["pid"] = 999
            write_samples()
            with self.assertRaisesRegex(ValueError, "native Bot PID"):
                verify()
            samples[0]["processes"][0]["pid"] = 90
            write_samples()
            (case / "report.json").write_text(json.dumps({**raw, "workload": {"errors": 0}}))
            with self.assertRaisesRegex(ValueError, "did not preserve"):
                verify()
            (case / "report.json").write_text(json.dumps(raw))
            left["mac_bot"]["clock_probes"]["before"][0] += 1
            with self.assertRaisesRegex(ValueError, "clock probes or selection differ"):
                verify()
            left["mac_bot"]["clock_probes"]["before"][0] -= 1
            right["mac_bot"]["clock"][0] = probes["before"][2]
            with self.assertRaisesRegex(ValueError, "clock probes or selection differ"):
                verify()
            right["mac_bot"]["clock"][0] = selected[0]
            right["mac_bot"]["clock_probes"]["before"] = clock_samples(start - 3_000_000_000, all_wide=True)
            with self.assertRaisesRegex(ValueError, "clock skew could not be bounded"):
                verify()


if __name__ == "__main__":
    unittest.main()
