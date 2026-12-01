from contextlib import ExitStack, contextmanager, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity


class CapacityEtcdTests(unittest.TestCase):
    def test_store_processes_use_the_same_bootstrap_and_distinct_data(self):
        for count, retention in ((1, None), (3, None), (3, 15)):
            with self.subTest(count=count, retention=retention), TemporaryDirectory() as temp, ExitStack() as stack:
                root = Path(temp)
                clients = [f"127.0.0.1:{2400 + i}" for i in range(count)]
                peers = [f"127.0.0.1:{2500 + i}" for i in range(count)]
                commands = []

                @contextmanager
                def start(command, log):
                    arguments = dict(zip(command[1::2], command[2::2]))
                    commands.append((arguments, log.name))
                    yield arguments["--name"]

                with patch.object(capacity, "process", start), patch.object(capacity, "wait_ready") as ready:
                    urls = capacity.start_etcd(stack, "etcd", root, root, clients, peers,
                                               retention_seconds=retention)

                names = [args["--name"] for args, _ in commands]
                peer_urls = ["http://" + address for address in peers]
                self.assertEqual(urls, ["http://" + address for address in clients])
                self.assertEqual(len(set(names)), count)
                ready.assert_called_once_with(list(zip(names, (url + "/readyz" for url in urls))))
                bootstrap = ",".join(f"{name}={url}" for name, url in zip(names, peer_urls))
                for index, (args, log) in enumerate(commands):
                    self.assertEqual(args["--initial-cluster"], bootstrap)
                    self.assertEqual(args["--listen-peer-urls"], peer_urls[index])
                    self.assertEqual(args["--advertise-client-urls"], urls[index])
                    self.assertEqual(Path(args["--data-dir"]), root / names[index])
                    self.assertNotIn("--wal-dir", args)
                    self.assertEqual(log, "etcd.log" if count == 1 else f"etcd-{names[index]}.log")
                    if retention is None:
                        self.assertNotIn("--auto-compaction-mode", args)
                        self.assertNotIn("--auto-compaction-retention", args)
                    else:
                        self.assertEqual(args["--auto-compaction-mode"], "periodic")
                        self.assertEqual(args["--auto-compaction-retention"], f"{retention}s")
                expected = {"configured_members": [
                    {"name": name, "client": client, "peer": peer}
                    for name, client, peer in zip(names, urls, peer_urls)
                ]}
                if retention is not None:
                    expected["auto_compaction"] = {"mode": "periodic", "retention_seconds": retention}
                self.assertEqual((root / "etcd-layout.json").read_text(), json.dumps(expected, indent=2) + "\n")

    def test_compaction_tuning_is_recorded_and_applied_to_every_native_voter(self):
        for batch, sleep in ((650, None), (None, 5), (650, 5), (1500, 15)):
            with self.subTest(batch=batch, sleep=sleep), TemporaryDirectory() as temp, ExitStack() as stack:
                root = Path(temp)
                clients = [f"127.0.0.1:{2400 + i}" for i in range(3)]
                peers = [f"127.0.0.1:{2500 + i}" for i in range(3)]
                commands = []

                @contextmanager
                def start(command, _):
                    commands.append(command)
                    yield command[2]

                with patch.object(capacity, "process", start), patch.object(capacity, "wait_ready"):
                    capacity.start_etcd(stack, "etcd", root, root, clients, peers, retention_seconds=60,
                                        compaction_batch_limit=batch, compaction_sleep_ms=sleep)
                layout = json.loads((root / "etcd-layout.json").read_text())
                expected = {}
                native = ["--auto-compaction-mode", "periodic", "--auto-compaction-retention", "60s"]
                if batch is not None:
                    expected["batch_limit"] = batch
                    native.extend(("--compaction-batch-limit", str(batch)))
                if sleep is not None:
                    expected["sleep_ms"] = sleep
                    native.extend(("--compaction-sleep-interval", f"{sleep}ms"))
                self.assertEqual(layout["auto_compaction"], {"mode": "periodic", "retention_seconds": 60})
                self.assertEqual(layout["compaction_tuning"], expected)
                self.assertEqual(len(commands), 3)
                for command in commands:
                    self.assertEqual(command[command.index("--auto-compaction-mode"):-1], native)

    def test_wal_root_must_exist_before_build_or_service_start(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            existing_file = root / "file"
            existing_file.touch()
            output = root / "out"
            for invalid in (root / "missing", existing_file):
                argv = ["capacity.py", "--output", str(output), "--etcd-wal-root", str(invalid)]
                stderr = StringIO()
                with (
                    self.subTest(path=invalid),
                    patch.object(sys, "argv", argv),
                    patch.object(capacity.shutil, "which") as find_binary,
                    patch.object(capacity.subprocess, "run") as run,
                    redirect_stderr(stderr),
                    self.assertRaises(SystemExit) as failed,
                ):
                    capacity.main()
                self.assertEqual(failed.exception.code, 2)
                self.assertIn("--etcd-wal-root must be an existing directory", stderr.getvalue())
                find_binary.assert_not_called()
                run.assert_not_called()
                self.assertFalse(output.exists())

    def test_wal_paths_are_absolute_per_voter_and_cleaned_after_shutdown(self):
        with TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            wal_root = root / "wal-root"
            wal_root.mkdir()
            sentinel = wal_root / "existing"
            sentinel.touch()
            alias = root / "alias"
            alias.symlink_to(wal_root, target_is_directory=True)
            output = root / "out"
            argv = ["capacity.py", "--output", str(output), "--scenarios", "mmo", "--workers", "1", "2",
                    "--etcd-members", "3", "--etcd-wal-root", str(alias)]
            started = {"mmo-1": {}, "mmo-2": {}}
            stopped = {"mmo-1": [], "mmo-2": []}

            @contextmanager
            def service(command, log):
                if command[0] != "etcd":
                    self.assertNotIn("--wal-dir", command)
                    config = Path(command[command.index("-mesh") + 1])
                    self.assertNotIn("wal", config.read_text())
                    yield log
                    return
                args = dict(zip(command[1::2], command[2::2]))
                name, path = args["--name"], Path(args["--wal-dir"])
                self.assertTrue(path.is_absolute())
                self.assertEqual(path.parent.parent, wal_root)
                self.assertEqual(path.name, name)
                self.assertNotEqual(path, Path(args["--data-dir"]))
                path.mkdir()
                marker = path / "wal"
                marker.touch()
                started[log.parent.name][name] = path
                try:
                    yield log
                finally:
                    self.assertTrue(marker.is_file())
                    stopped[log.parent.name].append(name)

            def ready(checks):
                if checks[0][0].parent.name == "mmo-2":
                    raise RuntimeError("simulated voter startup failure")

            def run(command, **kwargs):
                if Path(command[0]).name == "bot":
                    kwargs["stdout"].write("{}")
                return subprocess.CompletedProcess(command, 0)

            with (
                patch.object(sys, "argv", argv),
                patch.object(capacity.shutil, "which", return_value="etcd"),
                patch.object(capacity, "addresses", side_effect=lambda n: [f"127.0.0.1:{2300 + i}" for i in range(n)]),
                patch.object(capacity, "process", service),
                patch.object(capacity, "wait_ready", side_effect=ready),
                patch.object(capacity, "sample_metrics"),
                patch.object(capacity.subprocess, "run", side_effect=run),
                redirect_stdout(StringIO()),
                self.assertRaisesRegex(SystemExit, "mmo-2: simulated voter startup failure"),
            ):
                capacity.main()

            for case, members in started.items():
                self.assertEqual(list(members), ["capacity-0", "capacity-1", "capacity-2"])
                self.assertEqual(stopped[case], list(reversed(members)))
                self.assertEqual(len({path.parent for path in members.values()}), 1)
                self.assertTrue(all(not path.parent.exists() for path in members.values()))
            self.assertTrue(set(started["mmo-1"].values()).isdisjoint(started["mmo-2"].values()))
            self.assertEqual(list(wal_root.iterdir()), [sentinel])
            layout = json.loads((output / "mmo-1" / "etcd-layout.json").read_text())
            self.assertEqual(layout["wal_root"], str(wal_root))
            self.assertEqual({row["name"]: Path(row["wal_dir"]) for row in layout["configured_members"]}, started["mmo-1"])
