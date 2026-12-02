from contextlib import contextmanager, redirect_stdout
from hashlib import sha256
from io import StringIO
from itertools import count
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import UUID

import loaded_recovery_experiment as driver
import loaded_recovery_fixture as fixture
from loaded_recovery_modes import LEADER_FAULT_SECONDS, MODES, PLACEMENT_TIMER_SECONDS, STICKY_25K_MODE
import verify_loaded_recovery as verify
from wal_media_experiment import BACKEND, MOUNTS, PYTHON, WAL


MODE = "sticky-cross-10k"
FLAGS = ["--sticky-motion-pages", "--guarded-motion-v2", "--leader-first", "--mmo-round-recovery"]
OPTIONS = {"sticky_motion_pages": True, "guarded_motion_v2": True, "leader_first": True, "mmo_round_recovery": True}
BOOT_PATH = Path("/proc/sys/kernel/random/boot_id")


class LoadedModeTests(unittest.TestCase):
    def test_nocow_run_is_bound_to_its_private_volume_pair(self):
        token = "dwe-loaded-recovery-" + "1" * 32
        build = {"images": {"python": PYTHON}, "mount_initializer_sha256": sha256(MOUNTS.encode()).hexdigest()}
        storage = {"wal_mount": WAL, "backend_mount": BACKEND}
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            with (patch.object(driver.uuid, "uuid4", return_value=UUID("1" * 32)),
                  patch.object(driver, "check", side_effect=lambda argv, **_: argv[-1] if argv[2] == "create" else token),
                  patch.object(driver, "cleanup"), patch.object(driver.subprocess, "run") as docker):
                docker.return_value.returncode = 0
                self.assertEqual(driver.run_case(directory / "fixture", directory, STICKY_25K_MODE, btrfs_nocow=True, **OPTIONS), 0)
            command = json.loads((directory / "command.json").read_text())
        verify.verify_nocow_command(command, build, storage)
        wrong_volume = [part.replace(token + "-wal", "unowned-wal") for part in command]
        with self.assertRaisesRegex(ValueError, "freshly owned"):
            verify.verify_nocow_command(wrong_volume, build, storage)
        with self.assertRaisesRegex(ValueError, "different mount initializer"):
            verify.verify_nocow_command(command, build | {"mount_initializer_sha256": "missing"}, storage)

    def test_complete_offer_requires_observation_counts_and_worker_cadence(self):
        bot = {"requested_rounds": 24, "issues": [], "config": {"observers": 1000},
               "operations": {"observation_frame": {"attempts": 24}, "observe": {"attempts": 24000}}}
        cadence = {"gate": {"failures": []}}
        result = {"bot": bot, "unaffected_worker_cadence": cadence}
        self.assertEqual(verify.verify_complete_offer(result), [])
        bot["operations"]["observe"]["attempts"] = 23000
        bot["operations"]["observation_frame"]["attempts"] = 23
        bot["issues"].append("overran_slots")
        cadence["gate"]["failures"].append("node-3: 17.5 successful Tick Hz below 18")
        self.assertEqual(verify.verify_complete_offer(result), ["overran_slots", "incomplete_frame_offer",
                         "incomplete_observation_offer", "node-3: 17.5 successful Tick Hz below 18"])
        self.assertEqual(bot["issues"], ["overran_slots"])

    def test_driver_and_fixture_enable_both_strict_offers(self):
        for mode, entities, process_timeout, native in ((MODE, 10_000, 330, False),
                                                        (STICKY_25K_MODE, 25_000, 365, False),
                                                        (STICKY_25K_MODE, 25_000, 365, True)):
            with self.subTest(mode=mode, native=native):
                self.assert_driver_and_fixture_offer(mode, entities, process_timeout, native)

    def assert_driver_and_fixture_offer(self, mode, entities, process_timeout, native):
        token = "dwe-loaded-recovery-" + "1" * 32
        options = dict(OPTIONS, etcd_native_kv=native)
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            with (patch.object(driver.uuid, "uuid4", return_value=UUID("1" * 32)),
                  patch.object(driver, "check", side_effect=lambda argv, **_: argv[-1] if argv[2] == "create" else token),
                  patch.object(driver, "cleanup"), patch.object(driver.subprocess, "run") as docker):
                docker.return_value.returncode = 0
                self.assertEqual(driver.run_case(directory / "fixture", directory, mode, **options), 0)
                self.assertEqual(docker.call_args.kwargs["timeout"], process_timeout)
            command = json.loads((directory / "command.json").read_text())
            suffix = ["--mode", mode, "--output", "/evidence", *FLAGS]
            if native:
                suffix.append("--etcd-native-kv")
            self.assertEqual(command[-len(suffix):], suffix)
            verify.verify_placement_command(command, mode, True, guarded_motion_v2=True,
                                            leader_first=True, mmo_round_recovery=True, etcd_native_kv=native)

            (directory / "storage-layout.json").write_text(json.dumps({
                "backend_fs": "ext4", "wal_fs": "ext4", "backend_mount": temp, "wal_mount": temp,
            }))
            for name in ("worldd", "bot", "gatewayd", "worldctl", "loadedrecovery", "etcd", "etcdctl"):
                (directory / name).write_text(name)
            original_read = Path.read_text
            pids = count(100)
            captured = {}

            def read(path, *args, **kwargs):
                return "test-boot" if path == BOOT_PATH else original_read(path, *args, **kwargs)

            @contextmanager
            def process(*_args):
                yield SimpleNamespace(pid=next(pids))

            def measure(_output, _operator, workers, config, _recovery, _marker, _targets, command, *, leader_first):
                captured.update(worlds=list(workers), settings=json.loads(config.read_text()),
                                command=command, leader_first=leader_first)

            operator = {}
            with (patch.object(Path, "read_text", read), patch.object(fixture, "BIN", directory),
                  patch.object(fixture.capacity, "addresses", side_effect=lambda n: [f"127.0.0.1:{18000 + i}" for i in range(n)]),
                  patch.object(fixture.capacity, "start_etcd", return_value=["http://127.0.0.1:2379"]),
                  patch.object(fixture.capacity, "process", process), patch.object(fixture.capacity, "wait_ready"),
                  patch.object(fixture, "measure", measure)):
                fixture.run(mode, directory, operator, **options)
            self.assertEqual(captured["worlds"], [*(f"node-{i}" for i in range(8)), "standby"])
            self.assertEqual((operator["source"], operator["cell"], operator["source_pid"]), ("node-4", "cell-4", 104))
            self.assertEqual(operator["placement_fixture"]["mode"], "sticky")
            self.assertTrue(captured["leader_first"])
            self.assertIn("-mmo-round-recovery", captured["command"])
            self.assertEqual(captured["settings"]["tick_interval"], 50_000_000)
            self.assertTrue(captured["settings"]["sticky_motion_page_wire_v2"])
            self.assertEqual(captured["settings"].get("etcd_native_kv", False), native)
            self.assertEqual(operator.get("etcd_native_kv", False), native)
            args = captured["command"]
            expected = {"-entities": str(entities), "-movers": "1000", "-observers": "1000", "-duration": "120s",
                        "-round-interval": "5s", "-parallelism": "64", "-seed": "42", "-distribution": "cross-all"}
            self.assertEqual({key: args[args.index(key) + 1] for key in expected}, expected)
            self.assertEqual((LEADER_FAULT_SECONDS, MODES[mode].worker_fault_seconds, PLACEMENT_TIMER_SECONDS),
                             (20, 40, 90))

    def test_verifier_rejects_mismatched_10k_workload_counts_and_clock(self):
        config = {
            "entities_spawned": 10_000, "world_nodes": 8, "movers": 1000, "observers": 1000,
            "round_interval_ns": 5_000_000_000, "duration_requested_ns": 120_000_000_000, "seed": 42,
            "tick_interval_ns": 50_000_000, "parallelism": 64, "distribution": "cross-all",
        }
        progress = {"proof": "ticks_and_motion_during_outage"}
        verify.verify_placement_workload(MODE, config, progress)
        verify.verify_placement_workload(STICKY_25K_MODE, {**config, "entities_spawned": 25_000}, progress)
        with self.assertRaisesRegex(ValueError, "fixed live MMO offer"):
            verify.verify_placement_workload(STICKY_25K_MODE, config, progress)
        for key, value in config.items():
            if isinstance(value, int):
                with self.subTest(key=key), self.assertRaisesRegex(ValueError, "fixed live MMO offer"):
                    verify.verify_placement_workload(MODE, {**config, key: value - 1}, progress)
        with self.assertRaisesRegex(ValueError, "fixed live MMO offer"):
            verify.verify_placement_workload(MODE, config, {"proof": "bot_overlap_only"})
        legacy = {**config, "entities_spawned": 5_000, "movers": 256, "observers": 256, "parallelism": 16}
        for mode in ("coupled-cross-all", "sticky-cross-all"):
            verify.verify_placement_workload(mode, legacy, progress)
        with self.assertRaisesRegex(ValueError, "fixed live MMO offer"):
            verify.verify_placement_workload(MODE, legacy, progress)

    def test_legacy_pair_is_checked_with_or_without_the_separate_10k_case(self):
        pair = ["coupled-cross-all", "sticky-cross-all"]
        expected_build = {"commit": "same", "sha256": {}, "fixture_sha256": {}}

        def sample(_directory, *_args, **_kwargs):
            return {"bot": {"config": {}, "errors": 0, "completed_rounds": 24, "requested_rounds": 24},
                    "clock": {"boot_id": "boot"}, "placement": {"fixture": {"lease_seconds": 3}},
                    "storage": dict.fromkeys(("kernel", "machine", "wal_fs", "backend_fs", "etcd_version"), "same"),
                    "worker_progress": {"proof": "ticks_during_outage"},
                    "recovery_durations_ns": {"client_recovery_upper_bound_ns": 1000}}

        with TemporaryDirectory() as temp:
            output = Path(temp) / "verified.json"
            for selected in (pair, [*pair, MODE]):
                with (self.subTest(selected=selected), patch("sys.argv", ["verify", temp, str(output), *selected]),
                      patch.object(verify, "verify_case", sample), redirect_stdout(StringIO())):
                    with patch.object(verify, "verify_build", return_value=expected_build):
                        verify.main()
                    self.assertEqual(set(json.loads(output.read_text())["cases"]), set(selected))
                    with patch.object(verify, "verify_build",
                                      side_effect=lambda _, directory: {**expected_build, "commit": directory.name}):
                        with self.assertRaisesRegex(ValueError, "placement comparison arms do not share"):
                            verify.main()


if __name__ == "__main__":
    unittest.main()
