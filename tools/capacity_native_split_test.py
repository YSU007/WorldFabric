from collections import deque
from contextlib import ExitStack, nullcontext
from copy import deepcopy
from io import StringIO
import json
import os
from pathlib import Path, PureWindowsPath
import struct
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import capacity
import capacity_native_split as split
import capacity_windows_native as windows


def test_ports(placement=split.DEFAULT_PLACEMENT, *, persistent_samplers=False, t_edges=False):
    return split.Ports(tuple(range(32100, 32100 + split.PORT_COUNT)), placement, persistent_samplers, t_edges)


def write_json(path, value):
    path.write_text(json.dumps(value))


def worker_metrics(index, incarnation=None):
    return (f'dwe_world_worker_info{{node="node-{index}",incarnation="{incarnation or f"instance-{index}"}"}} 1\n'
            ).encode()


class SplitLaunchTest(unittest.TestCase):
    def test_split_ports_have_one_canonical_address_per_role(self):
        ports = test_ports()
        storage = ports.forwards()["storage"]
        self.assertEqual(storage, [value for i in range(3) for value in ("-L", f"{ports.store(i)}:{ports.store(i)}")])
        mesh = ports.forwards()["mesh"]
        self.assertEqual((mesh.count("-L"), mesh.count("-R")), (4, 8))
        for token, value in zip(mesh[::2], mesh[1::2], strict=True):
            match, target = value[:len(value)//2], value[len(value)//2+1:]
            self.assertEqual(match, target)
            self.assertTrue(match.startswith("127.0.0.1:"))
            ports_allowed = [ports.mesh(i) for i in ports.windows_workers] if token == "-L" else [
                address for i in ports.mac_workers for address in (ports.mesh(i), ports.ops(i))]
            self.assertIn(match, ports_allowed)
        with self.assertRaises(ValueError):
            split.Ports((32100,) * split.PORT_COUNT)
        with self.assertRaises(ValueError):
            split.Ports((True, *ports.numbers[1:]))

    def test_mac_interior_only_changes_the_worker_tunnel_routes(self):
        original = test_ports()
        ports = test_ports("mac-interior")
        self.assertEqual((ports.mac_workers, ports.windows_workers), ((2, 3, 4, 5), (0, 1, 6, 7)))
        self.assertEqual(ports.views(), original.views())
        self.assertEqual(ports.forwards()["storage"], original.forwards()["storage"])
        mesh = ports.forwards()["mesh"]
        forwards = list(zip(mesh[::2], mesh[1::2], strict=True))
        self.assertEqual(forwards, [('-L', f'{ports.mesh(i)}:{ports.mesh(i)}') for i in (0, 1, 6, 7)] +
                         [('-R', f'{endpoint}:{endpoint}') for i in (2, 3, 4, 5)
                          for endpoint in (ports.mesh(i), ports.ops(i))])
        with self.assertRaisesRegex(ValueError, "unknown native Worker placement"):
            test_ports("unrecognized")

    def test_mac_six_is_a_t_edge_only_placement_with_exact_private_forwards(self):
        baseline = test_ports("mac-interior", persistent_samplers=True, t_edges=True)
        ports = test_ports("mac-six", persistent_samplers=True, t_edges=True)
        self.assertEqual((ports.mac_workers, ports.windows_workers), ((0, 2, 3, 4, 5, 7), (1, 6)))
        self.assertEqual(ports.views(), baseline.views())
        self.assertEqual(ports.forwards()["storage"], baseline.forwards()["storage"])
        mesh = ports.forwards()["mesh"]
        self.assertEqual(list(zip(mesh[::2], mesh[1::2], strict=True)),
                         [("-L", f"{ports.mesh(i)}:{ports.mesh(i)}") for i in (1, 6)] +
                         [("-R", f"{endpoint}:{endpoint}") for i in (0, 2, 3, 4, 5, 7)
                          for endpoint in (ports.mesh(i), ports.ops(i))])
        self.assertEqual((mesh.count("-L"), mesh.count("-R")), (2, 12))
        for persistent, t_edges in ((True, False), (False, True), (False, False)):
            with self.assertRaisesRegex(ValueError, "mac-six is restricted"):
                test_ports("mac-six", persistent_samplers=persistent, t_edges=t_edges)

    def test_native_formal_offer_and_default_smoke_stay_fixed(self):
        root = PureWindowsPath(r"C:\Temp\dwe-fixture")
        old_name, old_formal = windows.plan("formal-10k", root)
        name, formal = windows.plan("formal-10k", root, worker_group=True)
        self.assertEqual((name, formal), (old_name, old_formal))
        argv = formal["argv"]
        expected = {"--workers": "8", "--entities": "100000", "--movers": "10000", "--observers": "10000",
                    "--tick-hz": "20", "--duration": "600s", "--round-interval": "5s", "--min-worker-tick-hz": "18"}
        self.assertEqual({key: argv[argv.index(key)+1] for key in expected}, expected)
        self.assertEqual(windows.plan("smoke", root)[0], "mmo-20hz-2")
        self.assertEqual(windows.plan("smoke", root, worker_group=True)[0], "mmo-20hz-8")

    def test_persistent_sampler_offer_adds_exactly_one_flag(self):
        root = PureWindowsPath(r"C:\Temp\dwe-fixture")
        _, old = windows.plan("formal-10k", root, worker_group=True)
        _, trial = windows.plan("formal-10k", root, worker_group=True, persistent_samplers=True)
        self.assertEqual(trial, {**old, "argv": old["argv"] + ["--persistent-samplers"], "persistent_samplers": True})
        with self.assertRaisesRegex(ValueError, "explicit two-host fixture"):
            windows.plan("formal-10k", root, persistent_samplers=True)

    def test_t_edge_formal_and_smoke_change_only_the_capacity_layout_and_run_same_binary(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for mode, control, actors, entities, duration in (
                    ("formal-10k-t-edges", "formal-10k", 10_000, 100_000, "600s"),
                    ("smoke-t-edges", "smoke", 16, 128, "15s")):
                with self.subTest(mode=mode):
                    branch = root / mode
                    flags = {"worker_group": True, "persistent_samplers": True}
                    name, arm = windows.plan(mode, branch, **flags)
                    control_name, baseline = windows.plan(control, branch, **flags)
                    argv = arm["argv"]
                    self.assertEqual(name, control_name)
                    self.assertEqual(argv.count("--mmo-t-edge-layout"), 1)
                    self.assertEqual([arg for arg in argv if arg != "--mmo-t-edge-layout"], baseline["argv"])
                    self.assertEqual(argv[-1], "--persistent-samplers")
                    self.assertEqual(windows.COMMIT, "bdd4b3bf372a90ae5637b3e575fbf9ffc9b64e15")
                    (branch / name / "wal-root").mkdir(parents=True)
                    binaries = {key: branch / f"{key}.exe" for key in windows.BINARIES}
                    for executable in binaries.values():
                        executable.touch()
                    with patch.object(capacity, "run_case") as run_case:
                        capacity.main(argv, prebuilt_binaries=binaries)
                    args, profile, workers, _ = run_case.call_args.args
                    self.assertEqual((profile, workers, args.movers, args.observers, args.entities, args.duration,
                                      args.world_size, args.chunk_size, args.min_worker_tick_hz),
                                     ("mmo", 8, actors, actors, entities, duration, 4096, 16, 18))
                    config = capacity.mesh_config(workers, profile, args)
                    public = split.t_edge_config(json.dumps(config))
                    self.assertNotIn(config["secret"], json.dumps(public))
                    self.assertNotIn(config["client_token"], json.dumps(public))
                    wanted = [(0, 0, 1024, 2048), (0, 2048, 1024, 4096), (1024, 0, 1536, 4096),
                              (1536, 0, 2048, 4096), (2048, 0, 2560, 4096), (2560, 0, 3072, 4096),
                              (3072, 0, 4096, 2048), (3072, 2048, 4096, 4096)]
                    self.assertEqual(list(public["assignments"].values()), [list(box) for box in wanted])
                    chunk_count = 0
                    covered = set()
                    for x1, y1, x2, y2 in wanted:
                        self.assertEqual((x2 - x1) * (y2 - y1), 4096**2 // 8)
                        chunks = {(x, y) for x in range(x1, x2, 16) for y in range(y1, y2, 16)}
                        self.assertFalse(covered.intersection(chunks))
                        covered.update(chunks)
                        chunk_count += len(chunks)
                    self.assertEqual(chunk_count, len(covered))
                    self.assertEqual(len(covered), 256**2)
            with self.assertRaisesRegex(ValueError, "two-host persistent fixture"):
                windows.plan("formal-10k-t-edges", root, worker_group=True)
            ports = test_ports()
            with self.assertRaisesRegex(ValueError, "T edges require.*persistent samplers"):
                split.Ports(ports.numbers, split.DEFAULT_PLACEMENT, True, True)

    def test_t_edge_discovery_requires_each_local_incarnation_and_authoritative_bounds(self):
        ports = split.Ports(test_ports().numbers, "mac-interior", True, True)
        config = capacity.mesh_config(8, "mmo", SimpleNamespace(world_size=4096, chunk_size=16, tick_hz=20,
                                                              mmo_t_edge_layout=True))
        node = "node-7"
        member = {"node": node, "cell": "cell-7", "endpoint": "http://" + ports.mesh(7), "incarnation": "real-7"}
        discovered = {"topology": config, "members": [member]}
        response = SimpleNamespace(status=200, length=0, read=lambda limit: json.dumps(discovered).encode())
        connection = SimpleNamespace(getresponse=lambda: nullcontext(response), request=lambda *args: None,
                                     close=lambda: None)
        with patch.object(split, "HTTPConnection", return_value=connection) as open_conn:
            self.assertEqual(split.active_t_edge(ports, 7, config["secret"], "real-7"), [3072, 2048, 4096, 4096])
            open_conn.assert_called_once_with("127.0.0.1", int(ports.mesh(7).rsplit(":", 1)[1]), timeout=3)
            with self.assertRaisesRegex(ValueError, "active node-7 incarnation"):
                split.active_t_edge(ports, 7, config["secret"], "stale")
            config["assignments"][0]["bounds"]["Max"]["X"] = 1008
            with self.assertRaisesRegex(ValueError, "fixed offer"):
                split.active_t_edge(ports, 7, config["secret"], "real-7")

    def test_worker_start_returns_process_only_when_owned_locally(self):
        class Local:
            pid = 101

            def __enter__(self):
                return self

            def __exit__(self, *ignored):
                return False

        mailbox = SimpleNamespace(closed=SimpleNamespace(is_set=lambda: False))
        ports = test_ports()
        group = split.WindowsWorkers(ports, mailbox, StringIO())
        self.assertEqual(group.addresses(3, 8), ports.views())
        with patch.object(capacity, "process", return_value=Local()) as start, ExitStack() as services:
            remote, local = group.start(services, 0, ["worldd"], Path("remote.log"), {})
            self.assertFalse(local)
            self.assertIsNone(remote.poll())
            self.assertFalse(hasattr(remote, "pid"))
            start.assert_not_called()
            owned, local = group.start(services, 4, ["worldd"], Path("local.log"), {})
            self.assertTrue(local)
            self.assertEqual({4: owned}, group.workers)
            start.assert_called_once_with(["worldd"], Path("local.log"))

        group = split.WindowsWorkers(test_ports("mac-interior"), mailbox, StringIO())
        with patch.object(capacity, "process", side_effect=lambda *_a, **_kw: Local()), ExitStack() as services:
            actual = [group.start(services, i, ["worldd"], Path("worker.log"), {})[1] for i in range(split.WORKERS)]
        self.assertEqual(actual, [True, True, False, False, False, False, True, True])
        self.assertEqual(set(group.workers), {0, 1, 6, 7})
        ports = test_ports("mac-six", persistent_samplers=True, t_edges=True)
        group = split.WindowsWorkers(ports, mailbox, StringIO())
        with patch.object(capacity, "process", side_effect=lambda *_a, **_kw: Local()) as launch, ExitStack() as services:
            for i in range(split.WORKERS):
                worker, local = group.start(services, i, ["worldd"], Path("worker.log"), {})
                self.assertEqual(hasattr(worker, "pid"), local)
                self.assertEqual(local, i in (1, 6))
        self.assertEqual(set(group.workers), {1, 6})
        self.assertEqual(launch.call_count, 2)

    def test_fixed_capacity_entrypoint_selects_the_opt_in_worker_launcher(self):
        with TemporaryDirectory() as base:
            root = Path(base)
            binaries = {name: root / name for name in ("etcd", "worldd", "bot")}
            for binary in binaries.values():
                binary.touch()
            group = object()
            for split_mode in (False, True):
                _, arm = windows.plan("smoke", root / str(split_mode), worker_group=split_mode)
                argv = arm["argv"]
                argv[argv.index("--output")+1] = str(root / str(split_mode))
                argv[argv.index("--etcd-wal-root")+1] = str(root)
                with patch.object(capacity, "run_case") as start:
                    capacity.main(argv, prebuilt_binaries=binaries, worker_group=group if split_mode else None)
                    self.assertEqual(start.call_args.args[1:3], ("mmo", 8 if split_mode else 2))
                    self.assertEqual(start.call_args.kwargs, {"worker_group": group} if split_mode else {})

    def test_worker_probe_checks_exact_local_pid_and_incarnation(self):
        ports = test_ports()
        service = SimpleNamespace(pid=125, poll=lambda: None)
        owners = split.netstat_owners(f"  TCP  {ports.mesh(4)}  0.0.0.0:0  LISTENING  125\n"
                                      f"  TCP  {ports.ops(4)}  0.0.0.0:0  LISTENING  125\n"
                                      f"  TCP  {ports.mesh(0)}  127.0.0.1:8943  ESTABLISHED  99\n")
        self.assertEqual(split.host_worker_record(service, 4, ports, owners, worker_metrics(4))["pid"], 125)
        with self.assertRaises(ValueError):
            split.host_worker_record(service, 4, ports, owners, worker_metrics(3))
        owners[ports.ops(4)] = 126
        with self.assertRaises(RuntimeError):
            split.host_worker_record(service, 4, ports, owners, worker_metrics(4))

    def test_control_round_trip_and_closed_pipe(self):
        source = StringIO()
        split.send(source, kind="launched", sha256="f" * 64)
        source.seek(0)
        mailbox = split.Mailbox(source)
        self.assertEqual(mailbox.receive("launched")["sha256"], "f" * 64)
        with self.assertRaises(RuntimeError):
            mailbox.receive("before", timeout=1)

    def test_launch_carries_the_effective_windows_limit_without_relaxing_it(self):
        data = b'{}'
        digest = split.file_digest(data)
        mailbox = SimpleNamespace(receive=lambda kind, **ignored: {"sha256": digest, "worker_placement": split.DEFAULT_PLACEMENT})
        with TemporaryDirectory() as directory:
            config = Path(directory) / "mesh.json"
            config.write_bytes(data)
            for override, environment in ((None, "4"), (4, "8")):
                output = StringIO()
                group = split.WindowsWorkers(test_ports(), mailbox, output)
                with patch.dict(os.environ, {"GOMAXPROCS": environment}, clear=True):
                    group.launch_external(config, override)
                message = json.loads(output.getvalue().removeprefix(split.FRAME))
                self.assertIs(type(message["gomaxprocs"]), int)
                self.assertEqual(message["gomaxprocs"], 4)
                self.assertEqual(message["sha256"], digest)
                self.assertEqual(message["worker_placement"], split.DEFAULT_PLACEMENT)
            for override, environment in ((None, {}), (None, {"GOMAXPROCS": "8"}), (8, {"GOMAXPROCS": "4"})):
                output = StringIO()
                group = split.WindowsWorkers(test_ports(), mailbox, output)
                with patch.dict(os.environ, environment, clear=True), self.assertRaisesRegex(ValueError, "GOMAXPROCS=4"):
                    group.launch_external(config, override)
                self.assertEqual(output.getvalue(), "")

    def test_handshake_rejects_the_other_worker_placement_in_both_directions(self):
        ports = test_ports("mac-interior")
        group = split.MacWorkers(ports, Path("output"), Path("worldd"), ExitStack(), Path("private"))
        with self.assertRaisesRegex(ValueError, "selected Worker placement"):
            group.launch({"worker_placement": split.DEFAULT_PLACEMENT})
        with TemporaryDirectory() as directory:
            config = Path(directory) / "mesh.json"
            config.write_bytes(b"{}")
            mailbox = SimpleNamespace(receive=lambda *_args, **_kw: {"sha256": split.file_digest(b"{}"),
                                                                  "worker_placement": split.DEFAULT_PLACEMENT})
            controller = split.WindowsWorkers(ports, mailbox, StringIO())
            with self.assertRaisesRegex(ValueError, "different mesh configuration or Worker placement"):
                controller.launch_external(config, 4)

    def test_mac_launches_only_the_selected_cells_and_keeps_shared_plan(self):
        ports = test_ports("mac-interior")
        settings = {"store_endpoints": ["http://" + ports.store(i) for i in range(split.MEMBERS)],
                    "assignments": [{"node": f"node-{i}", "cell": f"cell-{i}"} for i in range(split.WORKERS)]}
        data = json.dumps(settings).encode()
        message = {"config": split.b64encode(data).decode(), "sha256": split.file_digest(data), "gomaxprocs": 4,
                   "worker_placement": "mac-interior"}
        with (TemporaryDirectory() as directory, ExitStack() as logs,
              patch.object(split.subprocess, "Popen") as start, patch.object(capacity, "wait_ready") as ready):
            root = Path(directory)
            group = split.MacWorkers(ports, root, root / "worldd", logs, root)
            group.launch(message)
            self.assertEqual(group.config.read_bytes(), data)
            self.assertEqual(set(group.workers), {2, 3, 4, 5})
            expected = [capacity.worker_command(str(group.binary), group.config, i, ports.mesh(i), ports.ops(i),
                                                ",".join(settings["store_endpoints"])) for i in (2, 3, 4, 5)]
            self.assertEqual([call.args[0] for call in start.call_args_list], expected)
            self.assertEqual([address for _, address in ready.call_args.args[0]],
                             [f"http://{ports.mesh(i)}/readyz" for i in (2, 3, 4, 5)])

    def test_worker_liveness_short_circuits_waiting_bot(self):
        class Child:
            args = ["bot"]
            returncode = None

            def poll(self):
                return self.returncode

            def wait(self, timeout):
                raise subprocess.TimeoutExpired(self.args, timeout)

        calls = deque((None, "failed"))

        def guard():
            if calls.popleft():
                raise RuntimeError("a Worker stopped")

        with self.assertRaisesRegex(RuntimeError, "Worker stopped"):
            capacity.wait_sampled_bot(Child(), 10, check=guard)

    def test_mac_acknowledges_final_capture_after_stopping_workers(self):
        events = []
        group = split.MacWorkers(test_ports(), Path("output"), Path("worldd"), ExitStack(), Path("private"))
        with (patch.object(group, "capture", side_effect=lambda state, tunnels: events.append(state)),
              patch.object(group, "stop", side_effect=lambda: events.append("stopped")),
              patch.object(split, "send", side_effect=lambda out, kind: events.append(kind))):
            group.acknowledge_capture("before", {}, StringIO())
            group.acknowledge_capture("after", {}, StringIO())
        self.assertEqual(events, ["before", "before-captured", "after", "stopped", "after-captured"])

    def test_mac_workers_share_a_single_grace_and_force_deadline(self):
        events = []
        clock = [0.0]

        class Worker:
            def __init__(self, index, graceful=False):
                self.index = index
                self.graceful = graceful
                self.status = None

            def poll(self):
                return self.status

            def terminate(self):
                events.append(("terminate", self.index))
                if self.graceful:
                    self.status = 0

            def kill(self):
                events.append(("kill", self.index))
                self.status = -9

            def wait(self, timeout):
                events.append(("wait", self.index, timeout))
                if self.status is None:
                    clock[0] += timeout
                    raise subprocess.TimeoutExpired("worker", timeout)
                return self.status

        group = split.MacWorkers(test_ports(), Path("output"), Path("worldd"), ExitStack(), Path("private"))
        group.workers = {i: Worker(i, graceful=i == 0) for i in range(3)}
        with patch.object(split.time, "monotonic", side_effect=lambda: clock[0]):
            group.stop()
            group.stop()
        self.assertEqual(events, [("terminate", 0), ("terminate", 1), ("terminate", 2),
                                  ("wait", 0, split.MAC_SHUTDOWN_SECONDS), ("wait", 1, split.MAC_SHUTDOWN_SECONDS),
                                  ("wait", 2, 0), ("kill", 1), ("kill", 2),
                                  ("wait", 1, split.MAC_KILL_SECONDS), ("wait", 2, split.MAC_KILL_SECONDS)])
        self.assertEqual([worker.poll() for worker in group.workers.values()], [0, -9, -9])

    def test_mac_cleanup_failure_does_not_acknowledge_or_wait_again(self):
        group = split.MacWorkers(test_ports(), Path("output"), Path("worldd"), ExitStack(), Path("private"))
        process = SimpleNamespace(poll=lambda: None, terminate=lambda: None, kill=lambda: None)
        group.workers[0] = process
        with (patch.object(group, "capture"), patch.object(split, "send") as reply,
              patch.object(split, "wait_owned_workers", return_value=[process]) as wait):
            with self.assertRaisesRegex(RuntimeError, "cleanup deadline"):
                group.acknowledge_capture("after", {}, StringIO())
            group.stop()
        reply.assert_not_called()
        self.assertEqual(wait.call_count, 2)

    def test_windows_control_literal_quotes_and_never_needs_a_lan_listener(self):
        paths = dict(windows_python=r"C:\Bundle\python.exe", windows_tool=r"C:\O'Brien\tools\capacity_native_split.py",
                     windows_output=r"C:\Users\Test\AppData\Local\Temp\dwe-native",
                     windows_worldd=r"C:\Bundle\worldd.exe", windows_bot=r"C:\Bundle\bot.exe",
                     windows_etcd_zip=r"C:\Bundle\etcd.zip", windows_backend_root=r"I:\dwe-native-backend-test",
                     mode="formal-10k")
        result = split.windows_invocation(SimpleNamespace(**paths), test_ports())
        self.assertEqual(result[:4], ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand"])
        code = split.b64decode(result[-1]).decode("utf-16-le")
        self.assertIn("O''Brien", code)
        self.assertIn("'--ports'", code)
        self.assertNotIn("Invoke-Expression", code)
        self.assertNotIn("--worker-placement", code)
        interior = split.windows_invocation(SimpleNamespace(**paths), test_ports("mac-interior"))
        self.assertIn("'--worker-placement' 'mac-interior'", split.b64decode(interior[-1]).decode("utf-16-le"))
        self.assertNotIn("--persistent-samplers", code)
        persistent = split.windows_invocation(SimpleNamespace(**paths), test_ports(persistent_samplers=True))
        self.assertIn("'--persistent-samplers'", split.b64decode(persistent[-1]).decode("utf-16-le"))
        for mode in windows.T_EDGE_MODES:
            options = SimpleNamespace(**{**paths, "mode": mode})
            mac_six = split.windows_invocation(options, test_ports("mac-six", persistent_samplers=True, t_edges=True))
            command = split.b64decode(mac_six[-1]).decode("utf-16-le")
            self.assertIn(f"'--mode' '{mode}'", command)
            self.assertIn("'--worker-placement' 'mac-six'", command)
            self.assertIn("'--persistent-samplers'", command)
        paths["windows_tool"] = "not-absolute.py"
        with self.assertRaises(ValueError):
            split.windows_invocation(SimpleNamespace(**paths), test_ports())

    def test_16k_bot_adds_only_its_explicit_delegation_with_either_pause(self):
        paths = dict(windows_python=r"C:\Bundle\python.exe", windows_tool=r"C:\Bundle\tools\capacity_native_split.py",
                     windows_worldd=r"C:\Bundle\worldd.exe", windows_bot=r"C:\Bundle\bot.exe",
                     windows_etcd_zip=r"C:\Bundle\etcd.zip", windows_backend_root=None,
                     wal_on_h=True, etcd_native_kv=True)
        numbers = tuple(range(32100, 32100 + split.PORT_COUNT))
        ports = split.Ports(numbers, "mac-six", True, True, True)
        for mode in windows.T_EDGE_MODES:
            paths.update(mode=mode, windows_output="C:/Users/Test/AppData/Local/Temp/dwe-native-mmo-" + mode + "-" + "a"*32)
            for pause in (False, True):
                args = SimpleNamespace(**paths, compaction_sleep_5ms=pause)
                ctl = split.b64decode(split.windows_invocation(args, ports)[-1]).decode("utf-16-le")
                args.mac_bot_guard_hints16k = True
                variant = split.b64decode(split.windows_invocation(args, ports)[-1]).decode("utf-16-le")
                flag = " '--mac-bot-guard-hints16k'"
                self.assertEqual(variant.count(flag), 1)
                self.assertEqual(variant.replace(flag, ""), ctl)
                self.assertEqual("--compaction-sleep-5ms" in variant, pause)
                with self.assertRaisesRegex(ValueError, "requires the native Mac Bot"):
                    split.windows_invocation(args, split.Ports(numbers, "mac-six", True, True))
                args.etcd_native_kv = False
                with self.assertRaisesRegex(ValueError, "16K Bot requires"):
                    split.windows_invocation(args, ports)

    def test_16k_mac_executable_checks_explicit_clean_commit_and_full_digest(self):
        def arm64(commit, *, dirty=False):
            return struct.pack("<II", 0xFEEDFACF, 0x0100000C) + (
                "go1.27.1\npath\tdistributed_world_engine/cmd/bot\n"
                "build\tGOOS=darwin\nbuild\tGOARCH=arm64\nbuild\tCGO_ENABLED=0\n"
                f"build\tvcs.revision={commit}\nbuild\tvcs.modified={str(dirty).lower()}\n"
            ).encode()

        with TemporaryDirectory() as directory:
            path = Path(directory) / "bot"
            path.write_bytes(arm64(windows.COMMIT))
            split.mac_executable(path, "bot")
            with self.assertRaisesRegex(ValueError, "pinned 16K executable hash"):
                split.mac_executable(path, "bot", mac_bot_guard_hints16k=True)
            clean = arm64(windows.GUARD_HINTS16K_BOT_COMMIT)
            path.write_bytes(clean)
            with self.assertRaisesRegex(ValueError, "clean Go"):
                split.mac_executable(path, "bot")
            with patch.object(windows, "GUARD_HINTS16K_BOT_SHA256", split.sha256(clean).hexdigest()):
                split.mac_executable(path, "bot", mac_bot_guard_hints16k=True)
                path.write_bytes(clean + b"tampered")
                with self.assertRaisesRegex(ValueError, "pinned 16K executable hash"):
                    split.mac_executable(path, "bot", mac_bot_guard_hints16k=True)
            dirty = arm64(windows.GUARD_HINTS16K_BOT_COMMIT, dirty=True)
            path.write_bytes(dirty)
            with patch.object(windows, "GUARD_HINTS16K_BOT_SHA256", split.sha256(dirty).hexdigest()):
                with self.assertRaisesRegex(ValueError, "clean Go"):
                    split.mac_executable(path, "bot", mac_bot_guard_hints16k=True)


class OfflinePlacementTest(unittest.TestCase):
    def setUp(self):
        self.stage_evidence(split.DEFAULT_PLACEMENT)

    def stage_evidence(self, placement, *, t_edges=False):
        self.base = TemporaryDirectory()
        self.addCleanup(self.base.cleanup)
        root = Path(self.base.name)
        self.mac_root, self.win_root = root / "mac", root / "windows"
        self.case = self.win_root / "mmo-20hz-8" / "capacity" / "mmo-8"
        self.mac_root.mkdir()
        self.case.mkdir(parents=True)
        self.ports = test_ports(placement, persistent_samplers=t_edges, t_edges=t_edges)
        self.cluster = {"cluster_id": "deed", "members": {}}
        voters, configured = {}, []
        for i, name in enumerate(split.VOTER_KEYS):
            endpoint = "http://" + self.ports.store(i)
            voters[name] = {"endpoint": endpoint, "member_id": 100 + i, "cluster_id": int("deed", 16)}
            self.cluster["members"][name] = {"member_id": format(100 + i, "x")}
            configured.append({"name": name, "client": endpoint, "peer": "http://" + self.ports.endpoint(3+i)})
        write_json(self.case / "etcd-layout.json", {"configured_members": configured})
        write_json(self.win_root / "build.json", {"commit": windows.COMMIT})
        (self.case.parent.parent / "capacity.exit").write_text("0\n")
        recorded_root = PureWindowsPath(r"C:\Temp\dwe-fixture")
        write_json(self.case.parent.parent / "command.json",
                   ["--output", str(recorded_root / "mmo-20hz-8" / "capacity"),
                    "--etcd-wal-root", str(recorded_root / "mmo-20hz-8" / "wal-root")])
        binary = self.mac_root / "worldd"
        binary.write_bytes(struct.pack("<II", 0xFEEDFACF, 0x0100000C) +
                           ("go1.27.1\npath\tdistributed_world_engine/cmd/worldd\n"
                            "build\tGOOS=darwin\nbuild\tGOARCH=arm64\nbuild\tCGO_ENABLED=0\n"
                            f"build\tvcs.revision={windows.COMMIT}\nbuild\tvcs.modified=false\n").encode())
        scripts = windows.sha(Path(split.__file__))
        common = {"ports": list(self.ports.numbers), "shared_config_sha256": "e" * 64, "tool_sha256": scripts,
                  "capacity_exit": 0, "worker_placement": placement}
        self.mac = dict(common, mode="formal-10k", windows_backend_split=True, windows_output=str(recorded_root),
                        commit=windows.COMMIT, worldd_sha256=windows.sha(binary),
                        host={"system": "Darwin", "machine": "arm64", "id": "a"*64}, forwarding=self.ports.forwards(),
                        cleanup={f"node-{i}": 0 for i in self.ports.mac_workers}, transport_cleanup={"storage": -15, "mesh": -15})
        self.win = dict(common, host={"system": "Windows", "machine": "amd64", "id": "b"*64},
                        cleanup={f"node-{i}": 0 for i in self.ports.windows_workers})
        mac_workers, win_workers = {}, {}
        targets = [{"name": name, "pid": 400+j, "role": "etcd"} for j, name in enumerate(split.VOTER_KEYS)]
        targets.append({"name": "bot", "pid": 410, "role": "bot"})
        for i in range(split.WORKERS):
            record = {"pid": 550+i, "incarnation": f"instance-{i}", "ports": [self.ports.mesh(i), self.ports.ops(i)]}
            if i in self.ports.mac_workers:
                mac_workers[f"node-{i}"] = record
            else:
                win_workers[f"node-{i}"] = record
                targets.append({"name": f"node-{i}", "pid": record["pid"], "role": "worker"})
            for phase in ("before", "after"):
                (self.case / f"worker-{i}-{phase}.prom").write_bytes(worker_metrics(i))
                if i in self.ports.mac_workers:
                    (self.mac_root / f"worker-{i}-{phase}.prom").write_bytes(worker_metrics(i))
        write_json(self.case / "resource-observation.json", {"targets": targets})
        self.mac["phases"] = {
            when: dict(workers=deepcopy(mac_workers), voters=deepcopy(voters),
                       forward_listeners={**{self.ports.store(i): "storage" for i in range(split.MEMBERS)},
                                          **{self.ports.mesh(i): "mesh" for i in self.ports.windows_workers}},
                       windows_ready=list(win_workers),
                       local_process_snapshot={"missing": [], "processes": [
                           {"name": name, "pid": row["pid"]} for name, row in mac_workers.items()]})
            for when in ("before", "after")}
        self.win["phases"] = {
            when: dict(workers=deepcopy(win_workers), voters=deepcopy(voters),
                       voter_listener_pids={name: 400+j for j, name in enumerate(split.VOTER_KEYS)}, forward_listeners=[
                address for i in self.ports.mac_workers for address in (self.ports.mesh(i), self.ports.ops(i))])
            for when in ("before", "after")}

    def verify(self, placement=split.DEFAULT_PLACEMENT):
        with patch.object(split.wal, "check_cluster", return_value=self.cluster) as audit:
            result = split.verify_placement(self.mac_root, self.win_root, self.mac, self.win, placement)
            audit.assert_called_once()
        return result

    def test_exact_two_os_placements_and_no_forward_pids(self):
        result = self.verify()
        self.assertEqual(result["cluster_id"], "deed")
        self.assertEqual(set(result["workers"]["mac"]), {"node-0", "node-1", "node-2", "node-3"})
        self.assertEqual(set(result["workers"]["windows"]), {"node-4", "node-5", "node-6", "node-7"})

    def test_mac_interior_runs_the_same_identity_checks_with_exact_hosts(self):
        self.stage_evidence("mac-interior")
        result = self.verify("mac-interior")
        self.assertEqual(result["worker_placement"], "mac-interior")
        self.assertEqual(set(result["workers"]["mac"]), {"node-2", "node-3", "node-4", "node-5"})
        self.assertEqual(set(result["workers"]["windows"]), {"node-0", "node-1", "node-6", "node-7"})
        with self.assertRaisesRegex(ValueError, "selected Worker placement"):
            self.verify()
        del self.mac["cleanup"]["node-4"]
        self.mac["cleanup"]["node-0"] = 0
        with self.assertRaisesRegex(ValueError, "fixed native Worker placement"):
            self.verify("mac-interior")

    def test_matching_manifest_labels_cannot_reclassify_worker_evidence(self):
        self.mac["worker_placement"] = self.win["worker_placement"] = "mac-interior"
        self.mac["forwarding"] = test_ports("mac-interior").forwards()
        with self.assertRaisesRegex(ValueError, "fixed native Worker placement"):
            self.verify("mac-interior")

    def test_verify_binds_requested_mode_to_both_hosts_and_windows_gates(self):
        observed = {"worker": {"fresh": 0, "reused": 3}, "etcd": {"fresh": 3, "reused": 3}}
        for evidence in (self.mac, self.win):
            evidence.update(persistent_samplers=True, sampler_connections=observed)
        args = SimpleNamespace(mac_evidence=self.mac_root, windows_evidence=self.win_root,
                               output=self.mac_root.parent / "verified.json", worker_placement=self.ports.worker_placement,
                               persistent_samplers=True)
        for root, manifest, evidence in ((self.mac_root, split.MAC_MANIFEST, self.mac),
                                         (self.win_root, split.WINDOWS_MANIFEST, self.win)):
            write_json(root / manifest, evidence)

        def windows_gates(_mode, _root, path, **options):
            self.assertTrue(options["persistent_samplers"])
            write_json(path, {"passed": True, "issues": [], "sampler_connections": observed})
            return 0

        with (patch.object(split.wal, "check_cluster", return_value=self.cluster),
              patch.object(windows, "verify", side_effect=windows_gates)):
            self.assertEqual(split.verify(args), 0)
            self.assertEqual(split.wal.read(args.output)["sampler_connections"], observed)
            args.output.unlink()
            args.persistent_samplers = False
            self.assertEqual(split.verify(args), 1)
            self.assertIn("transport differs", split.wal.read(args.output)["issues"][0])
            args.output.unlink()
            args.persistent_samplers = True
            self.mac["sampler_connections"] = {**observed, "worker": {"fresh": False, "reused": 3}}
            write_json(self.mac_root / split.MAC_MANIFEST, self.mac)
            self.assertEqual(split.verify(args), 1)
            self.assertIn("connection counts differ", split.wal.read(args.output)["issues"][0])

    def stage_t_edges(self, placement, mode):
        self.stage_evidence(placement, t_edges=True)
        bounds = split.t_edge_nodes()
        digest = self.mac["shared_config_sha256"]
        for manifest, indices in ((self.mac, self.ports.mac_workers), (self.win, self.ports.windows_workers)):
            manifest.update(t_edges=True, persistent_samplers=True, mode=mode)
            for phase in manifest["phases"].values():
                phase["t_edge_evidence"] = {
                    "config_sha256": digest,
                    "config": {"bounds": [0, 0, 4096, 4096], "chunk_size": 16, "assignments": bounds},
                    "active": {f"node-{i}": list(bounds[f"node-{i}"]) for i in indices},
                }
        return bounds

    def test_t_edge_verifier_requires_every_host_phase_and_explicit_mode(self):
        bounds = self.stage_t_edges("mac-interior", "formal-10k-t-edges")

        def audit():
            return split.verify_placement(self.mac_root, self.win_root, self.mac, self.win,
                                          "mac-interior", t_edges=True)

        with patch.object(split.wal, "check_cluster", return_value=self.cluster):
            self.assertEqual(audit()["active_cell_bounds"], bounds)
            phase = self.win["phases"]["after"]["t_edge_evidence"]
            phase["active"]["node-7"][1] = 2032
            with self.assertRaisesRegex(ValueError, "Windows after T-edge proof"):
                audit()
            phase["active"]["node-7"][1] = 2048
            phase["config_sha256"] = "c" * 64
            with self.assertRaisesRegex(ValueError, "Windows after T-edge proof"):
                audit()
        write_json(self.mac_root / split.MAC_MANIFEST, self.mac)
        write_json(self.win_root / split.WINDOWS_MANIFEST, self.win)
        args = SimpleNamespace(mac_evidence=self.mac_root, windows_evidence=self.win_root,
                               output=self.mac_root.parent / "verified.json", worker_placement="mac-interior",
                               persistent_samplers=True)
        self.assertEqual(split.verify(args), 1)
        self.assertIn("explicitly selected", split.wal.read(args.output)["issues"][0])

    def test_mac_six_offline_verifier_binds_all_workers_and_exact_windows_processes(self):
        for mode in windows.T_EDGE_MODES:
            with self.subTest(mode=mode):
                bounds = self.stage_t_edges("mac-six", mode)
                observed = {"worker": {"fresh": 0, "reused": 8}, "etcd": {"fresh": 3, "reused": 3}}
                self.mac["sampler_connections"] = self.win["sampler_connections"] = observed
                write_json(self.mac_root / split.MAC_MANIFEST, self.mac)
                write_json(self.win_root / split.WINDOWS_MANIFEST, self.win)
                manifest = split.wal.read(self.case / "resource-observation.json")
                rows = self.case / "resource-samples.jsonl"

                def write_process_sample(processes):
                    rows.write_text(json.dumps({"kind": "process", "processes": processes, "missing": []}) + "\n")

                write_process_sample(manifest["targets"])
                output = self.mac_root.parent / "verified.json"
                arguments = ["verify", "--mode", mode, "--worker-placement", "mac-six", "--persistent-samplers",
                             "--mac-evidence", str(self.mac_root), "--windows-evidence", str(self.win_root),
                             "--output", str(output)]

                def capacity_gate(selected, path, report, *, separate_backend, worker_group, persistent_samplers):
                    self.assertEqual((selected, path), (mode, self.win_root.resolve()))
                    self.assertTrue(separate_backend and worker_group and persistent_samplers)
                    write_json(report, {"passed": False, "issues": ["test capacity gate still failed"],
                                        "sampler_connections": observed})
                    return 1

                with (patch.object(split.wal, "check_cluster", return_value=self.cluster),
                      patch.object(windows, "verify", side_effect=capacity_gate)):
                    self.assertEqual(split.main(arguments), 1)
                    audit = split.wal.read(output)
                    self.assertEqual(audit["fixture"], split.MAC_SIX_FIXTURE)
                    self.assertEqual(audit["issues"], ["test capacity gate still failed"])
                    placement = audit["placement"]
                    self.assertEqual(placement["role_counts"],
                                     {"mac_workers": 6, "windows_workers": 2, "windows_voters": 3, "windows_bots": 1})
                    self.assertEqual(set(placement["workers"]["windows"]), {"node-1", "node-6"})
                    self.assertEqual(placement["active_cell_bounds"], bounds)
                    self.assertEqual(audit["sampler_connections"], observed)
                    output.unlink()

                    forged = deepcopy(manifest["targets"])
                    forged[-1]["pid"] = self.mac["phases"]["before"]["workers"]["node-7"]["pid"]
                    write_process_sample(forged)
                    self.assertEqual(split.main(arguments), 1)
                    self.assertIn("process sample does not match the two fixed local Workers",
                                  split.wal.read(output)["issues"][0])
                    output.unlink()
                    write_process_sample(manifest["targets"])
                    self.win["phases"]["after"]["forward_listeners"].pop()
                    write_json(self.win_root / split.WINDOWS_MANIFEST, self.win)
                    self.assertEqual(split.main(arguments), 1)
                    self.assertIn("forwarding was incomplete", split.wal.read(output)["issues"][0])

    def test_16k_offline_verifier_requires_both_manifests_and_preserves_fixed_gate(self):
        mode = "formal-10k-t-edges"
        flag = "mac_bot_guard_hints16k"
        self.stage_t_edges("mac-six", mode)
        observed = {"worker": {"fresh": 0, "reused": 8}, "etcd": {"fresh": 3, "reused": 3}}
        self.mac.update(windows_output="C:/Temp/dwe-native-mmo-" + mode + "-" + "a"*32,
                        windows_backend_split=False, wal_on_h=True, etcd_native_kv=True,
                        sampler_connections=observed, **{flag: True})
        self.win.update(sampler_connections=observed, **{flag: True})
        output = self.mac_root.parent / "verified.json"
        kwargs = dict(mac_evidence=self.mac_root, windows_evidence=self.win_root, output=output,
                      worker_placement="mac-six", persistent_samplers=True, mode=mode,
                      mac_bot=True, wal_on_h=True, etcd_native_kv=True)

        def capacity_gate(_mode, _root, report, **options):
            self.assertIs(options[flag], True)
            write_json(report, {"passed": False, "issues": ["fixed gate failure"], "sampler_connections": observed})
            return 1

        def record():
            write_json(self.mac_root / split.MAC_MANIFEST, self.mac)
            write_json(self.win_root / split.WINDOWS_MANIFEST, self.win)

        with (patch.object(split, "verify_placement", return_value={}),
              patch.object(split, "verify_mac_bot", return_value={}) as bot,
              patch.object(windows, "verify", side_effect=capacity_gate)):
            for pause in (False, True):
                if pause:
                    self.mac["compaction_sleep_5ms"] = True
                record()
                args = SimpleNamespace(**kwargs, **{flag: True}, compaction_sleep_5ms=pause)
                self.assertEqual(split.verify(args), 1)
                result = split.wal.read(output)
                self.assertIs(result[flag], True)
                self.assertEqual(result["issues"], ["fixed gate failure"])
                self.assertIs(bot.call_args.kwargs[flag], True)
                output.unlink()
                setattr(args, flag, False)
                self.assertEqual(split.verify(args), 1)
                self.assertIn("Bot hint bound differs", split.wal.read(output)["issues"][0])
                output.unlink()
                setattr(args, flag, True)
                del self.win[flag]
                record()
                self.assertEqual(split.verify(args), 1)
                self.assertIn("Bot hint bound differs", split.wal.read(output)["issues"][0])
                output.unlink()
                self.win[flag] = True

    def test_raw_sampler_tally_counts_errors_without_relaxing_etcd_gate(self):
        worker = "worker-ticks.jsonl"
        resource = "resource-samples.jsonl"
        start, end = 100, 300
        stamps = {"started_unix_ns": 123, "ended_unix_ns": 220}
        with (self.case / worker).open("w") as stream:
            for state, started in (("fresh", 12), ("reused", 123), ("reused", 124)):
                row = {**stamps, "started_unix_ns": started, "http_connection": state}
                stream.write(json.dumps(row) + "\n")
        with (self.case / resource).open("w") as stream:
            stream.write(json.dumps({**stamps, "kind": "process"}) + "\n")
            for state, error in (("fresh", {}), ("reused", {"error": "WinError 10048"})):
                row = {**stamps, **error, "kind": "etcd", "name": "capacity-0", "http_connection": state}
                stream.write(json.dumps(row) + "\n")
        window = {"workload_started_unix_ns": start, "workload_ended_unix_ns": end, "marker_unix_ns": start}
        manifest = {**window, "status": "partial", "periods_ms": {"process": 2000}, "memory_budget_exhausted": False,
                    "sampler_connections": {"fresh": 1, "reused": 1}}
        write_json(self.case / "resource-observation.json", manifest)
        write_json(self.case / "worker-cadence.json", {"sampler_connections": {"fresh": 0, "reused": 2}})
        self.assertEqual(windows.check_sampler_counts(self.case, start, end), {
            "worker": {"fresh": 0, "reused": 2}, "etcd": {"fresh": 1, "reused": 1},
        })
        with self.assertRaisesRegex(ValueError, "etcd scrape error"):
            split.wal.storage_samples(self.case, start, end, allow_partial_process=True)
        manifest["sampler_connections"]["reused"] = 2
        write_json(self.case / "resource-observation.json", manifest)
        with self.assertRaisesRegex(ValueError, "etcd sampler connection evidence differs"):
            windows.check_sampler_counts(self.case, start, end)

    def test_rejects_reusing_worker_or_voter_in_another_place(self):
        self.mac["phases"]["after"]["workers"]["node-0"]["pid"] += 1
        with self.assertRaisesRegex(ValueError, "restarted"):
            self.verify()
        self.mac["phases"]["after"]["workers"]["node-0"]["pid"] -= 1
        self.mac["phases"]["after"]["voters"]["capacity-0"]["member_id"] += 1
        with self.assertRaisesRegex(ValueError, "same three Windows voters"):
            self.verify()

    def test_rejects_unmatched_forwarded_metrics_and_resource_pid(self):
        path = self.case / "worker-0-after.prom"
        path.write_bytes(worker_metrics(0, "different"))
        with self.assertRaisesRegex(ValueError, "forwarded diagnostics"):
            self.verify()
        path.write_bytes(worker_metrics(0))
        path = self.case / "resource-observation.json"
        contents = json.loads(path.read_text())
        contents["targets"][-1]["pid"] += 1
        write_json(path, contents)
        with self.assertRaisesRegex(ValueError, "forwarded Worker or missed"):
            self.verify()

    def test_rejects_split_host_source_and_cleanup_mismatches(self):
        self.mac["host"]["id"] = self.win["host"]["id"]
        with self.assertRaisesRegex(ValueError, "separate native"):
            self.verify()
        self.mac["host"]["id"] = "a"*64
        self.mac["shared_config_sha256"] = "f"*64
        with self.assertRaisesRegex(ValueError, "shared|share"):
            self.verify()
        self.mac["shared_config_sha256"] = "e"*64
        self.mac["transport_cleanup"]["mesh"] = None
        with self.assertRaisesRegex(ValueError, "teardown"):
            self.verify()


if __name__ == "__main__":
    unittest.main()
