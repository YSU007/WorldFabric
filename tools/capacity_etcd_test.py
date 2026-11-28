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
        for count, retention, max_ops in ((1, None, None), (3, None, None), (3, 15, 128), (3, None, 256)):
            with self.subTest(count=count, retention=retention, max_ops=max_ops), TemporaryDirectory() as temp, ExitStack() as stack:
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
                                               retention_seconds=retention, max_txn_ops=max_ops)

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
                    if max_ops is None:
                        self.assertNotIn("--max-txn-ops", args)
                    else:
                        self.assertEqual(args["--max-txn-ops"], str(max_ops))
                expected = {"configured_members": [
                    {"name": name, "client": client, "peer": peer}
                    for name, client, peer in zip(names, urls, peer_urls)
                ]}
                if retention is not None:
                    expected["auto_compaction"] = {"mode": "periodic", "retention_seconds": retention}
                if max_ops is not None:
                    expected["max_txn_ops"] = max_ops
                self.assertEqual((root / "etcd-layout.json").read_text(), json.dumps(expected, indent=2) + "\n")

    def test_invalid_budgets_fail_before_build(self):
        for flags, error in (
            (["--fused-work-read-budget", "96"], "requires --fused-work-tick-read"),
            (["--fused-work-read-budget", "95"], "invalid choice"),
            (["--fused-work-read-budget", "193"], "invalid choice"),
            (["--etcd-max-txn-ops", "127"], "invalid choice"),
            (["--etcd-max-txn-ops", "257"], "invalid choice"),
        ):
            with self.subTest(flags=flags), TemporaryDirectory() as temp:
                output = Path(temp) / "output"
                stderr = StringIO()
                with (patch.object(sys, "argv", ["capacity.py", "--output", str(output), *flags]),
                      patch.object(capacity.shutil, "which") as find_binary, redirect_stderr(stderr),
                      self.assertRaises(SystemExit) as failed):
                    capacity.main()
                self.assertEqual(failed.exception.code, 2)
                self.assertIn(error, stderr.getvalue())
                find_binary.assert_not_called()
                self.assertFalse(output.exists())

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
                    "--etcd-members", "3", "--etcd-wal-root", str(alias), "--etcd-max-txn-ops", "192",
                    "--revisioned-work-index", "--fused-work-tick-read", "--fused-work-read-budget", "192"]
            started = {"mmo-1": {}, "mmo-2": {}}
            stopped = {"mmo-1": [], "mmo-2": []}

            @contextmanager
            def service(command, log):
                if command[0] != "etcd":
                    self.assertNotIn("--wal-dir", command)
                    config = Path(command[command.index("-mesh") + 1])
                    self.assertNotIn("wal", config.read_text())
                    self.assertEqual(json.loads(config.read_text())["fused_work_read_budget"], 192)
                    yield log
                    return
                args = dict(zip(command[1::2], command[2::2]))
                self.assertEqual(args["--max-txn-ops"], "192")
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
            self.assertEqual(layout["max_txn_ops"], 192)
            self.assertEqual(json.loads((output / "mmo-1" / "report.json").read_text())["fused_work_read_budget"], 192)
