from contextlib import ExitStack, contextmanager, redirect_stdout
from hashlib import sha256
from io import StringIO
from itertools import count
import json
from pathlib import Path
import shutil
import signal
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from uuid import UUID

import loaded_recovery_experiment as driver
import loaded_recovery_fixture as fixture
from loaded_recovery_modes import (
    GUARDED_BACKUP_ACKS, GUARDED_BACKUP_ROUTE_EVIDENCE, GUARDED_BACKUP_ROUTE_FIELD, GUARDED_BACKUP_ROUTE_FLAG,
    GUARDED_INPUT_ENDPOINTS, MODES, PRECISE_WORKER_FAULT_FLAG, REPLICA_QUERY_PARALLELISM_FIELD, REPLICA_QUERY_PARALLELISM_FLAG,
    SETUP_BUDGET_FLAG, SOAK_COMPACTION_LIMIT_FLAG, STANDBY_EARLY_FENCE_COUNTER, STANDBY_FAILURE_PROBE_BEFORE,
    STANDBY_FAILURE_PROBE_CONFIG, STANDBY_FAILURE_PROBE_FIELD, STANDBY_FAILURE_PROBE_FLAG,
    STANDBY_FAILURE_PROBE_GAUGE, STICKY_25K_MODE, STICKY_25K_SOAK_MODE,
    WORKER_FAULT_MAX_LAG_NS, WORKER_FAULT_PREPARE_NS,
)
import verify_loaded_recovery as verify
from wal_media_experiment import BACKEND, MOUNTS, PYTHON, WAL
from worker_cadence import _worker_metrics


MODE = "sticky-cross-10k"
FLAGS = ["--sticky-motion-pages", "--guarded-motion-v2", "--leader-first", "--mmo-round-recovery"]
OPTIONS = {"sticky_motion_pages": True, "guarded_motion_v2": True, "leader_first": True, "mmo_round_recovery": True}
BOOT_PATH = Path("/proc/sys/kernel/random/boot_id")


class LoadedModeTests(unittest.TestCase):
    def test_fixture_platform_binds_staged_architecture_command_and_bot(self):
        token = "dwe-loaded-recovery-" + "1" * 32
        for selected, docker_arch in ((None, "aarch64"), ("arm64", "aarch64"), ("amd64", "x86_64")):
            with self.subTest(selected=selected), TemporaryDirectory() as temp:
                directory = Path(temp)
                options = {"fixture_goarch": selected} if selected else {}
                with (patch.object(driver.uuid, "uuid4", return_value=UUID("1" * 32)),
                      patch.object(driver, "check", side_effect=lambda argv, **_: argv[-1] if argv[2] == "create" else token),
                      patch.object(driver, "cleanup"), patch.object(driver.subprocess, "run") as docker):
                    docker.return_value.returncode = 0
                    self.assertEqual(driver.run_case(directory / "fixture", directory, 'pilot', **options), 0)
                command_path = directory / "command.json"
                command = json.loads(command_path.read_text())
                goarch = selected or "arm64"
                platform = f"linux/{goarch}"
                index = command.index('--platform')
                self.assertEqual(command[index:index + 2], ['--platform', platform])
                self.assertEqual(docker.call_args.args[0], command)
                build = {} if selected is None else {
                    "fixture_goarch": selected, "versions": {"docker": f"29.1 linux {docker_arch} Debian"},
                    "build": {"env_overrides": {"GOOS": "linux", "GOARCH": selected}},
                }
                bot = {"architecture": goarch}
                verify.verify_fixture_platform(directory, build, bot)
                wrong = 'amd64' if goarch == 'arm64' else 'arm64'
                with self.assertRaisesRegex(ValueError, "Bot architecture"):
                    verify.verify_fixture_platform(directory, build, {"architecture": wrong})
                for forged in (command[:index] + command[index + 2:], [*command, f"--platform={platform}"],
                               [*command[:index+1], f"linux/{wrong}", *command[index+2:]]):
                    command_path.write_text(json.dumps(forged))
                    with self.assertRaisesRegex(ValueError, "Docker platform"):
                        verify.verify_fixture_platform(directory, build, bot)
                command_path.write_text(json.dumps(command))
                with self.assertRaisesRegex(ValueError, "Docker architecture"):
                    verify.verify_fixture_platform(directory, {**build, "versions": {"docker": f"29.1 linux {wrong}"}}, bot)
                with self.assertRaisesRegex(ValueError, "binary build target"):
                    verify.verify_fixture_platform(directory, {**build, "build": {"env_overrides": {
                        "GOOS": "linux", "GOARCH": wrong,
                    }}}, bot)
                command_path.unlink()
                if selected is None:
                    verify.verify_fixture_platform(directory, {}, {})

    def test_runner_uses_architecture_returned_by_staging(self):
        source = Path(driver.__file__).resolve().parents[1]
        with TemporaryDirectory() as temp:
            root = Path(temp)
            etcd = root / "etcd"
            etcd.touch()
            output = root / "result"

            def stage(src, stage_root, binary, **_):
                self.assertEqual((src, binary), (source, etcd.resolve()))
                staged = stage_root / "fixture"
                shutil.copytree(source / "tools", staged / "tools", ignore=shutil.ignore_patterns("__pycache__"))
                (stage_root / "build.json").write_text('{"fixture_goarch":"amd64"}\n')
                return staged

            args = ["loaded-recovery", "--source", str(source), "--output", str(output),
                    "--etcd", str(etcd), "--mode", "pilot"]
            with (patch("sys.argv", args), patch.object(driver, "stage_fixture", side_effect=stage),
                  patch.object(driver, "run_case", return_value=0) as launch):
                self.assertEqual(driver.main(), 0)
            self.assertEqual(launch.call_args.kwargs["fixture_goarch"], "amd64")
            metadata = json.loads((output / "pilot" / "build.json").read_text())
            self.assertEqual(metadata["fixture_goarch"], "amd64")
            self.assertNotIn("setup_budget_seconds", metadata)
            self.assertNotIn("process_timeout_seconds", metadata)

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
        for rounds, observations in ((24, 24_000), (120, 120_000)):
            with self.subTest(rounds=rounds):
                bot = {"requested_rounds": rounds, "issues": [], "config": {"observers": 1000},
                       "operations": {"observation_frame": {"attempts": rounds}, "observe": {"attempts": observations}}}
                cadence = {"gate": {"failures": []}}
                result = {"bot": bot, "unaffected_worker_cadence": cadence}
                self.assertEqual(verify.verify_complete_offer(result), [])
                bot["operations"]["observe"]["attempts"] = observations - 1000
                bot["operations"]["observation_frame"]["attempts"] = rounds - 1
                bot["issues"].append("overran_slots")
                cadence["gate"]["failures"].append("node-3: 17.5 successful Tick Hz below 18")
                self.assertEqual(verify.verify_complete_offer(result), ["overran_slots", "incomplete_frame_offer",
                                 "incomplete_observation_offer", "node-3: 17.5 successful Tick Hz below 18"])
                self.assertEqual(bot["issues"], ["overran_slots"])

    def test_driver_and_fixture_enable_strict_offers(self):
        for mode, entities, process_timeout, native, duration, arm_timeout, schedule, preferred in (
            (MODE, 10_000, 330, False, 120, 90, (20, 40, 90), False),
            (STICKY_25K_MODE, 25_000, 365, False, 120, 90, (20, 40, 90), False),
            (STICKY_25K_MODE, 25_000, 365, True, 120, 90, (20, 40, 90), False),
            (STICKY_25K_SOAK_MODE, 25_000, 845, False, 600, 420, (240, 360, 480), False),
            (STICKY_25K_SOAK_MODE, 25_000, 845, False, 600, 420, (240, 360, 480), True),
        ):
            with self.subTest(mode=mode, native=native, preferred=preferred):
                self.assert_driver_and_fixture_offer(mode, entities, process_timeout, native, duration, arm_timeout, schedule, preferred)

    def test_soak_compaction_batch_limit_preserves_the_offered_workload(self):
        self.assert_driver_and_fixture_offer(STICKY_25K_SOAK_MODE, 25_000, 845, False,
                                             600, 420, (240, 360, 480), True, batch_limit=1500, precise=True)
        for mode, limit, pattern in ((STICKY_25K_MODE, 1500, 'requires.*sticky-cross-25k-soak'),
                                     (STICKY_25K_SOAK_MODE, 0, 'must be a positive integer')):
            options = {**OPTIONS, "compaction_batch_limit": limit}
            with TemporaryDirectory() as temp, self.subTest(mode=mode, limit=limit):
                root = Path(temp)
                with self.assertRaisesRegex(ValueError, pattern):
                    driver.run_case(root / "fixture", root, mode, **options)
                with self.assertRaisesRegex(ValueError, pattern):
                    fixture.run(mode, root, {}, **options)
                self.assertEqual(list(root.iterdir()), [])

    def test_25k_soak_setup_budget_changes_only_the_setup_and_outer_deadlines(self):
        self.assert_driver_and_fixture_offer(STICKY_25K_SOAK_MODE, 25_000, 1065, False,
                                             600, 420, (240, 360, 480), True, batch_limit=1500, precise=True,
                                             setup_seconds=420)
        for mode, seconds in ((STICKY_25K_MODE, 420), (STICKY_25K_SOAK_MODE, 0), (STICKY_25K_SOAK_MODE, 601)):
            with self.subTest(mode=mode, seconds=seconds), TemporaryDirectory() as temp:
                root = Path(temp)
                choices = {"setup_budget_seconds": seconds, **OPTIONS}
                with self.assertRaisesRegex(ValueError, "--setup-budget-seconds"):
                    driver.run_case(root / "fixture", root, mode, **choices)
                with self.assertRaisesRegex(ValueError, "--setup-budget-seconds"):
                    fixture.run(mode, root, {}, **choices)
                self.assertEqual(list(root.iterdir()), [])

    def test_setup_marker_hard_budget_evidence_and_legacy_default(self):
        billion = 1_000_000_000
        offset = 1_700_000_000 * billion
        wait_start = 10 * billion
        marker = offset + wait_start + (420 * billion - 1)
        with patch.object(fixture, "wait_file", return_value=marker) as wait, patch.object(fixture, "clock_pair") as clock:
            old = {"mode": STICKY_25K_SOAK_MODE}
            self.assertEqual(fixture.wait_for_load_start(Path("start"), object(), old), marker)
            self.assertEqual(wait.call_args.args[-1], 200)
            self.assertNotIn("setup_wait", old)
            clock.assert_not_called()
            verify.verify_setup_offer({}, old, None)

            chosen = {"mode": STICKY_25K_SOAK_MODE, "setup_budget_seconds": 420}
            start = {"unix_ns": offset + wait_start, "monotonic_ns": wait_start}
            observed = {"unix_ns": offset + wait_start + 420 * billion, "monotonic_ns": wait_start + 420 * billion}
            clock.side_effect = [start, observed]
            self.assertEqual(fixture.wait_for_load_start(Path("start"), object(), chosen), marker)
            self.assertEqual(wait.call_args.args[-1], 420)
            manifest = {"setup_budget_seconds": 420, "process_timeout_seconds": 1065}
            verify.verify_setup_offer(manifest, chosen, 420)
            with self.assertRaisesRegex(ValueError, "manifest or operator"):
                verify.verify_setup_offer({**manifest, "process_timeout_seconds": 845}, chosen, 420)
            with self.assertRaisesRegex(ValueError, "default fixture"):
                verify.verify_setup_offer(manifest, chosen, None)
            chosen.update(clock_before={"monotonic_ns": wait_start - 1, "unix_ns": start["unix_ns"] - 1},
                          bot_exited_monotonic_ns=1031 * billion,
                          clock_after={"monotonic_ns": 1032 * billion, "unix_ns": offset + 1032 * billion})
            window = [marker, marker + 600 * billion]
            self.assertEqual(verify.verify_setup_wait(chosen, window, 420)["observed_wait_ns"], 420 * billion)
            observed["monotonic_ns"] += 1
            with self.assertRaisesRegex(ValueError, "within its setup budget"):
                verify.verify_setup_wait(chosen, window, 420)
            clock.side_effect = [start, observed]
            with self.assertRaisesRegex(ValueError, "within its setup budget"):
                fixture.wait_for_load_start(Path("start"), object(), chosen)

    def test_25k_soak_replica_query_parallelism_is_explicit_and_attested(self):
        field, flag, mode = REPLICA_QUERY_PARALLELISM_FIELD, REPLICA_QUERY_PARALLELISM_FLAG, STICKY_25K_SOAK_MODE
        self.assert_driver_and_fixture_offer(mode, 25_000, 1065, False, 600, 420, (240, 360, 480), True,
                                             batch_limit=1500, precise=True, setup_seconds=420, query_parallelism=4)
        for rejected_mode, value in ((MODE, 4), (mode, 1), (mode, 17), (mode, 4.0), (mode, True)):
            with self.subTest(mode=rejected_mode, value=value), self.assertRaisesRegex(ValueError, flag):
                driver.run_case(Path(), Path(), rejected_mode, replica_query_parallelism=value)

        manifest = {field: 4, "fixture_sha256": {"worker_cadence.py": "a" * 64}}
        operator = {"mode": mode, "source": "node-4", "successor": "standby",
                    "unaffected_workers": ["node-2"], field: 4}
        verify.verify_replica_query_offer(manifest, operator, 4)
        for build, selection in (({}, 4), ({**manifest, "fixture_sha256": {}}, 4), (manifest, None),
                                 ({**manifest, field: 4.0}, 4)):
            with self.subTest(build=build, selection=selection), self.assertRaisesRegex(ValueError, "replica query"):
                verify.verify_replica_query_offer(build, operator, selection)
        verify.verify_replica_query_offer({}, {"mode": mode}, None)

        offset = 1_700_000_000_000_000_000
        timing = {"fault_started_ns": 200, "recovered_ns": 300, "offset_samples_ns": [offset]}
        window = [offset + 100, offset + 400]
        metrics = b"dwe_world_ticks_total 50\ndwe_world_tick_failures_total 0\n"
        gauge = b"dwe_world_replica_query_parallelism 4\n"

        def sample(name, instant, contents):
            return {"worker": name, "started_monotonic_ns": instant, "ended_monotonic_ns": instant + 1,
                    "started_unix_ns": offset + instant, "ended_unix_ns": offset + instant + 1,
                    **_worker_metrics(metrics + contents)}

        captures = [sample("node-4", 150, gauge), sample("node-2", 180, gauge), sample("standby", 350, gauge)]
        result = verify.verify_replica_query_samples(captures, operator, timing, window, 4)
        self.assertEqual(result, {"configured": 4, "active_samples_before_worker_fault": {"node-4": 1, "node-2": 1},
                                  "standby_samples_after_recovery": 1})
        for invalid in (b"", gauge + gauge, gauge.replace(b"4", b"5")):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "node-2 formal sample"):
                verify.verify_replica_query_samples([captures[0], sample("node-2", 180, invalid), captures[2]],
                                                    operator, timing, window, 4)
        for misplaced in (sample("standby", 250, gauge), sample("standby", 401, gauge)):
            with self.assertRaisesRegex(ValueError, "recovered standby"):
                verify.verify_replica_query_samples([*captures[:2], misplaced], operator, timing, window, 4)

    def test_25k_soak_guarded_backup_route_is_bot_only(self):
        mode = STICKY_25K_SOAK_MODE
        self.assert_driver_and_fixture_offer(mode, 25_000, 1065, False, 600, 420, (240, 360, 480), True,
                                             batch_limit=1500, precise=True, setup_seconds=420, backup_route=True)
        for rejected_mode, flags in ((MODE, OPTIONS), (mode, {})):
            with self.subTest(mode=rejected_mode, flags=flags), self.assertRaisesRegex(ValueError, GUARDED_BACKUP_ROUTE_FLAG):
                driver.run_case(Path(), Path(), rejected_mode, guarded_backup_route=True, **flags)

    def test_25k_soak_attests_one_early_standby_fence(self):
        mode = STICKY_25K_SOAK_MODE
        self.assert_driver_and_fixture_offer(mode, 25_000, 1065, False, 600, 420, (240, 360, 480), False,
                                             batch_limit=1500, precise=True, setup_seconds=420, probe_ms=1000)
        for invalid_mode, number, flags in ((MODE, 1000, OPTIONS), (mode, 1000, {}),
                                            (mode, 749, OPTIONS), (mode, 3000, OPTIONS), (mode, True, OPTIONS)):
            with self.subTest(mode=invalid_mode, number=number), self.assertRaisesRegex(ValueError, STANDBY_FAILURE_PROBE_FLAG):
                driver.run_case(Path(), Path(), invalid_mode, standby_failure_probe_ms=number, **flags)
        with TemporaryDirectory() as temp:
            folder = Path(temp)
            operator = {"mode": mode, "source": "node-4", "successor": "standby",
                        STANDBY_FAILURE_PROBE_FIELD: 750, "successor_guarded_sample": {"started_ns": 80, "ended_ns": 90},
                        "standby_failure_probe_config": {role: {"path": "/fixture/mesh.json", "grace_ns": 750_000_000}
                                                         for role in ("shared", "standby")}}
            identity = 'dwe_world_worker_info{world="lab",space="game",node="standby",cell="cell-4",incarnation="run-1"} 1\n'
            def metrics(count, grace="0.750000"):
                return f"{identity}{STANDBY_FAILURE_PROBE_GAUGE} {grace}\n{STANDBY_EARLY_FENCE_COUNTER} {count}\n"

            with (patch.object(fixture.capacity, "fetch_worker_metrics", return_value=metrics(0).encode()),
                  patch.object(fixture.time, "monotonic_ns", side_effect=(20, 25))):
                fixture.capture_standby_metrics(folder, operator, "standby-ops", "before")
            self.assertFalse((folder / "standby-writes-before.prom").exists())
            self.assertEqual((folder / STANDBY_FAILURE_PROBE_BEFORE).read_text(), metrics(0))
            verify.verify_standby_failure_probe_offer(folder, {STANDBY_FAILURE_PROBE_FIELD: 750}, operator, 750,
                                                     guarded_motion_v2=True)
            with self.assertRaisesRegex(ValueError, "explicit fixture option"):
                verify.verify_standby_failure_probe_offer(folder, {}, operator, None, guarded_motion_v2=True)
            (folder / 'worker-commands.json').write_text(json.dumps({node: ["/fixture/bin/worldd", "-mesh", "/fixture/mesh.json"]
                                                                   for node in ("node-4", "standby")}))
            recovery = {"world": "lab", "space": "game", "cell": "cell-4", "successor": "standby",
                        "successor_after": {"incarnation": "run-1"}}
            clock = {"fault_started_ns": 30, "recovery_process_exited_ns": 60, "bot_exited_ns": 100}
            successor = folder / "successor-after-recovery.prom"
            successor.write_text(metrics(1))
            def prove():
                return verify.verify_standby_failure_probe_samples(folder, operator, recovery, clock,
                                                                  {"recovered_monotonic_ns": 15}, 750)

            self.assertEqual(prove()["early_fence_delta"], 1)
            for wrong, message in ((metrics(0), "exactly one early fence"), (metrics(2), "exactly one early fence"),
                                   (metrics(1, "0.751"), "different failure-probe grace"),
                                   (metrics(1).replace("run-1", "run-2"), "armed Worker incarnation")):
                successor.write_text(wrong)
                with self.assertRaisesRegex(ValueError, message):
                    prove()
            successor.write_text(metrics(1))
            operator["standby_failure_probe_before_sample"]["ended_ns"] = 31
            with self.assertRaisesRegex(ValueError, "outside its recovery phase"):
                prove()

    def assert_driver_and_fixture_offer(self, mode, entities, process_timeout, native, duration, arm_timeout, schedule, preferred,
                                        batch_limit=None, precise=False, setup_seconds=None, query_parallelism=None, backup_route=False, probe_ms=None):
        token = "dwe-loaded-recovery-" + "1" * 32
        options = dict(OPTIONS, etcd_native_kv=native, standby_leader_writes=preferred, compaction_batch_limit=batch_limit,
                       precise_worker_fault=precise, setup_budget_seconds=setup_seconds,
                       replica_query_parallelism=query_parallelism, guarded_backup_route=backup_route, standby_failure_probe_ms=probe_ms)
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
            if preferred:
                suffix.append("--standby-leader-writes")
            if batch_limit is not None:
                suffix.extend((SOAK_COMPACTION_LIMIT_FLAG, str(batch_limit)))
            if precise:
                suffix.append(PRECISE_WORKER_FAULT_FLAG)
            if setup_seconds is not None:
                suffix.extend((SETUP_BUDGET_FLAG, str(setup_seconds)))
            if query_parallelism is not None:
                suffix.extend((REPLICA_QUERY_PARALLELISM_FLAG, str(query_parallelism)))
            if backup_route:
                suffix.append(GUARDED_BACKUP_ROUTE_FLAG)
            if probe_ms is not None:
                suffix.extend((STANDBY_FAILURE_PROBE_FLAG, str(probe_ms)))
            self.assertEqual(command[-len(suffix):], suffix)
            verify.verify_placement_command(command, mode, True, guarded_motion_v2=True,
                                            leader_first=True, mmo_round_recovery=True, etcd_native_kv=native,
                                            standby_leader_writes=preferred, compaction_batch_limit=batch_limit,
                                            precise_worker_fault=precise, setup_budget_seconds=setup_seconds,
                                            replica_query_parallelism=query_parallelism, guarded_backup_route=backup_route, standby_failure_probe_ms=probe_ms)
            choices = {key: value for key, value in options.items() if key != "sticky_motion_pages"}
            if batch_limit is not None:
                option = command.index(SOAK_COMPACTION_LIMIT_FLAG)
                for forged in (command[:option] + command[option + 2:], [*command[:option + 1], "1000", *command[option + 2:]],
                               [f"{SOAK_COMPACTION_LIMIT_FLAG}=1500", *command]):
                    with self.assertRaisesRegex(ValueError, "recorded command"):
                        verify.verify_placement_command(forged, mode, True, **choices)
            if precise:
                with self.assertRaisesRegex(ValueError, "recorded command"):
                    verify.verify_placement_command([part for part in command if part != PRECISE_WORKER_FAULT_FLAG],
                                                    mode, True, **choices)
                with self.assertRaisesRegex(ValueError, "recorded command"):
                    verify.verify_placement_command([PRECISE_WORKER_FAULT_FLAG, *command], mode, True, **choices)
            if setup_seconds is not None:
                flag = command.index(SETUP_BUDGET_FLAG)
                wrong = [*command[:flag + 1], "200", *command[flag + 2:]]
                with self.assertRaisesRegex(ValueError, "recorded command"):
                    verify.verify_placement_command(wrong, mode, True, **choices)

            if query_parallelism is not None:
                flag = command.index(REPLICA_QUERY_PARALLELISM_FLAG)
                for forged in ([*command[:flag + 1], "2", *command[flag + 2:]],
                               [f"{REPLICA_QUERY_PARALLELISM_FLAG}=4", *command],
                               command[:flag]):
                    with self.assertRaisesRegex(ValueError, "recorded command"):
                        verify.verify_placement_command(forged, mode, True, **choices)

            if backup_route:
                for forged in (command[:-1], [*command, GUARDED_BACKUP_ROUTE_FLAG],
                               [*command[:-1], GUARDED_BACKUP_ROUTE_FLAG + "=true"]):
                    with self.assertRaisesRegex(ValueError, "recorded command"):
                        verify.verify_placement_command(forged, mode, True, **choices)

            if probe_ms is not None:
                with self.assertRaisesRegex(ValueError, "recorded command"):
                    verify.verify_placement_command([*command[:-1], "1001"], mode, True, **choices)

            (directory / "storage-layout.json").write_text(json.dumps({
                "backend_fs": "ext4", "wal_fs": "ext4", "backend_mount": temp, "wal_mount": temp,
            }))
            for name in ("worldd", "bot", "gatewayd", "worldctl", "loadedrecovery", "etcd", "etcdctl"):
                (directory / name).write_text(name)
            original_read = Path.read_text
            pids = count(100)
            captured = {}
            launched = []

            def read(path, *args, **kwargs):
                return "test-boot" if path == BOOT_PATH else original_read(path, *args, **kwargs)

            @contextmanager
            def process(command, _log):
                launched.append(command)
                yield SimpleNamespace(pid=next(pids))

            def measure(_output, _operator, workers, config, recovery, _marker, _targets, command, *, leader_first):
                captured.update(worlds=list(workers), settings=json.loads(config.read_text()),
                                command=command, recovery=recovery, leader_first=leader_first,
                                bot_settings=json.loads(Path(command[2]).read_text()))

            operator = {}
            with (patch.object(Path, "read_text", read), patch.object(fixture, "BIN", directory),
                  patch.object(fixture.capacity, "addresses", side_effect=lambda n: [f"127.0.0.1:{18000 + i}" for i in range(n)]),
                  patch.object(fixture.capacity, "start_etcd", return_value=["http://127.0.0.1:2379"]) as start_etcd,
                  patch.object(fixture.capacity, "process", process), patch.object(fixture.capacity, "wait_ready"),
                  patch.object(fixture, "measure", measure)):
                fixture.run(mode, directory, operator, **options)
            self.assertEqual(start_etcd.call_args.kwargs["retention_seconds"], 30)
            self.assertEqual(start_etcd.call_args.kwargs["quota_backend_bytes"], 6 * (1 << 30))
            self.assertEqual(start_etcd.call_args.kwargs.get("compaction_batch_limit"), batch_limit)
            self.assertEqual([len(ports) for ports in start_etcd.call_args.args[-2:]], [3, 3])
            self.assertEqual(captured["worlds"], [*(f"node-{i}" for i in range(8)), "standby"])
            self.assertEqual((operator["source"], operator["cell"], operator["source_pid"]), ("node-4", "cell-4", 104))
            self.assertEqual(operator["placement_fixture"]["mode"], "sticky")
            self.assertTrue(captured["leader_first"])
            self.assertIn("-mmo-round-recovery", captured["command"])
            self.assertEqual(captured["settings"]["tick_interval"], 50_000_000)
            self.assertTrue(captured["settings"]["sticky_motion_page_wire_v2"])
            self.assertEqual(captured["settings"].get("etcd_native_kv", False), native)
            self.assertFalse(captured["settings"].get("etcd_leader_write_preference", False))
            overrides = [command[command.index("-node") + 1] for command in launched
                         if "-etcd-leader-write-preference" in command]
            self.assertEqual(overrides, ["standby"] if preferred else [])
            self.assertIs(operator.get("standby_leader_writes", False), preferred)
            self.assertIs(operator.get("precise_worker_fault", False), precise)
            self.assertEqual(operator.get("setup_budget_seconds"), setup_seconds)
            self.assertEqual(operator.get(STANDBY_FAILURE_PROBE_FIELD), probe_ms)
            self.assertEqual(captured["settings"].get(STANDBY_FAILURE_PROBE_CONFIG),
                             probe_ms * 1_000_000 if probe_ms is not None else None)
            if probe_ms is not None:
                self.assertTrue((directory / "worker-commands.json").is_file())
                self.assertEqual({role: entry["grace_ns"] for role, entry in operator["standby_failure_probe_config"].items()},
                                 dict.fromkeys(("shared", "standby"), probe_ms * 1_000_000))
            self.assertEqual(captured["settings"].get(REPLICA_QUERY_PARALLELISM_FIELD), query_parallelism)
            self.assertEqual(operator.get(REPLICA_QUERY_PARALLELISM_FIELD), query_parallelism)
            if preferred:
                recorded = json.loads((directory / "worker-commands.json").read_text())
                self.assertEqual(recorded, dict(zip(captured["worlds"], launched[:-1])))

            evidence_path = directory / GUARDED_BACKUP_ROUTE_EVIDENCE
            if backup_route:
                proof = json.loads(evidence_path.read_text())
                successor_url = launched[-2][8]
                required_endpoints = [successor_url]
                self.assertEqual(captured["bot_settings"], captured["settings"] | {GUARDED_INPUT_ENDPOINTS: required_endpoints})
                self.assertEqual(proof[GUARDED_INPUT_ENDPOINTS], required_endpoints)
                for role, name in (("bot", "bot"), ("gateway", "gatewayd")):
                    self.assertEqual(proof[role]["binary"], str(directory / name))
                    proof[role]["binary"] = f"/fixture/bin/{name}"
                evidence_path.write_text(json.dumps(proof))
                self.assertNotIn(launched[-1][-1], evidence_path.read_text())  # Gateway private join token.
                self.assertNotIn(GUARDED_INPUT_ENDPOINTS, captured["settings"])
                raw_bot = {"ingress_endpoints": 8, GUARDED_BACKUP_ACKS: 3,
                           "workload": {"operations": {"input": {"attempts": 8, "errors": 1}}}}
                selected = {GUARDED_BACKUP_ROUTE_FIELD: True}
                recovery = {"endpoints": {"successor": successor_url}}
                self.assertEqual(verify.verify_guarded_backup_offer(directory, selected, operator, raw_bot, True,
                                                                   guarded_motion_v2=True), 3)
                self.assertEqual(verify.verify_guarded_backup_bindings(directory, operator, recovery, raw_bot, 3),
                                 {"endpoint": successor_url, "normal_ingress_endpoints": 8, "acknowledged": 3})
                for false_count in (0, 8, True, 3.5):
                    with self.assertRaisesRegex(ValueError, "positive guarded backup"):
                        verify.verify_guarded_backup_offer(directory, selected, operator, {**raw_bot, GUARDED_BACKUP_ACKS: false_count},
                                                          True, guarded_motion_v2=True)
                for wrong in ({**proof, GUARDED_INPUT_ENDPOINTS: [launched[0][8]]},
                              {**proof, "bot": {**proof["bot"], "ingress": [*proof["bot"]["ingress"], successor_url]}},
                              {**proof, "service_meshes": {proof["gateway"]["mesh"]: required_endpoints}}):
                    evidence_path.write_text(json.dumps(wrong))
                    with self.assertRaisesRegex(ValueError, "guarded"):
                        verify.verify_guarded_backup_bindings(directory, operator, recovery, raw_bot, 3)
            else:
                self.assertFalse(evidence_path.exists())
                self.assertEqual(captured["bot_settings"], captured["settings"])
                self.assertEqual(verify.verify_guarded_backup_offer(directory, {}, operator, {}, False,
                                                                   guarded_motion_v2=True), 0)

            self.assertEqual(operator.get("etcd_native_kv", False), native)
            args = captured["command"]
            expected = {"-entities": str(entities), "-movers": "1000", "-observers": "1000", "-duration": f"{duration}s",
                        "-round-interval": "5s", "-parallelism": "64", "-seed": "42", "-distribution": "cross-all"}
            self.assertEqual({key: args[args.index(key) + 1] for key in expected}, expected)
            args = captured["recovery"]
            self.assertEqual(args[args.index("--arm-timeout") + 1], str(arm_timeout))
            self.assertEqual(args[args.index("--recovery-timeout") + 1], "45")
            workload = MODES[mode]
            self.assertEqual((workload.leader_fault_seconds, workload.worker_fault_seconds, workload.placement_timer_seconds),
                             schedule)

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

    def test_verifier_requires_full_soak_offer(self):
        config = {
            "entities_spawned": 25_000, "world_nodes": 8, "movers": 1000, "observers": 1000,
            "round_interval_ns": 5_000_000_000, "duration_requested_ns": 600_000_000_000, "seed": 42,
            "tick_interval_ns": 50_000_000, "parallelism": 64, "distribution": "cross-all",
        }
        progress = {"proof": "ticks_and_motion_during_outage"}
        verify.verify_placement_workload(STICKY_25K_SOAK_MODE, config, progress)
        for key, value in (
            ("duration_requested_ns", 120_000_000_000),
            ("round_interval_ns", 10_000_000_000),
            ("tick_interval_ns", 100_000_000),
            ("entities_spawned", 24_999),
            ("movers", 256),
            ("observers", 256),
        ):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "fixed live MMO offer"):
                verify.verify_placement_workload(STICKY_25K_SOAK_MODE, {**config, key: value}, progress)

    def test_soak_fault_injection_keeps_the_armed_gateway_and_fence(self):
        second = 1_000_000_000
        start = 1_700_000_000 * second
        nonce = "f" * 32
        schedule = {"mode": "sticky", "timer_id": "held-timer", "timer_at_unix_ns": start + 480 * second}
        primary = Mock()
        primary.poll.return_value = None
        primary.wait.return_value = -signal.SIGKILL
        bot = Mock()
        bot.poll.return_value = None
        probe = Mock()
        probe.wait.return_value = 0
        fence = Mock()
        fence.wait.return_value = 0
        fence.poll.return_value = 0
        workers = {"node-4": fixture.Worker(primary, "source", "source-metrics"),
                   "standby": fixture.Worker(Mock(), "target", "target-metrics")}
        operator = {"mode": STICKY_25K_SOAK_MODE, "source": "node-4", "successor": "standby", "cell": "cell-4"}
        steps = []
        receipts = {"sample_monotonic_ns": [3, 4], "reads": {}}

        def capture_receipts(directory, worldctl, *, scope):
            self.assertEqual(worldctl, fixture.BIN / "worldctl")
            self.assertTrue((directory / "recovery" / "fault-applied").is_file())
            self.assertEqual(scope, {})
            steps.append("gateway_receipts")
            return receipts

        @contextmanager
        def start_gateway(command, _log):
            steps.append("arm_gateway")
            self.assertEqual(command[command.index("--fixture-timer-at-ns") + 1], str(start + 480 * second))
            yield probe

        def wait(at, *_children):
            steps.append((at - start) // second)

        with TemporaryDirectory() as temp:
            directory = Path(temp)
            (directory / "recovery").mkdir()
            with (patch.object(fixture, "wait_for_load_time", side_effect=wait),
                  patch.object(fixture, "time", SimpleNamespace(time_ns=Mock(side_effect=[
                      start + 242 * second, start + 366 * second]), monotonic_ns=Mock(return_value=1))),
                  patch.object(fixture, "clock_pair", return_value={"monotonic_ns": 2, "unix_ns": start + 360 * second}),
                  patch.object(fixture.capacity, "fetch_worker_metrics", return_value=b"dwe_world_real_entities 3104\n"),
                  patch.object(fixture.capacity, "process", start_gateway),
                  patch.object(fixture.subprocess, "Popen") as popen,
                  patch.object(fixture, "read_nonce", side_effect=[{"nonce": nonce, "player": 42,
                                                                      "fixture_placement": schedule}, {"nonce": nonce}]),
                  patch.object(fixture, "stop_leader", return_value={}),
                  patch.object(fixture, "preflight", return_value={}),
                  patch.object(fixture, "fence_line", side_effect=lambda _fence, phase, **_: steps.append(phase)),
                  patch.object(fixture, "collect_gateway_majority", side_effect=capture_receipts)):
                popen.return_value.__enter__.return_value = fence
                fixture.inject_fault(directory, operator, workers, directory / "mesh.json", {},
                                     ["gateway-acceptance"], bot, start, voters=("leader",))
            command = popen.call_args.args[0]
            self.assertEqual(command[command.index("-handshake-timeout") + 1], "420s")
            self.assertEqual(steps, [8, "arm_gateway", "armed", 240, 360, "passed", "settled", "gateway_receipts"])
            self.assertEqual(json.loads((directory / fixture.GATEWAY_MAJORITY_FILE).read_text()), receipts)
            primary.kill.assert_called_once_with()
            self.assertEqual(operator["source_real_entities_at_fault"], 3104)
            self.assertTrue(operator["bot_alive_at_timer"])

    def test_precise_worker_fault_prepares_early_and_validates_before_signal(self):
        start = 1_700_000_000_000_000_000
        boundary = start + MODES[STICKY_25K_SOAK_MODE].worker_fault_seconds * 1_000_000_000
        begin = boundary - WORKER_FAULT_PREPARE_NS
        offset = start - 10_000_000_000
        nonce = 'f' * 32

        for scenario in ('success', 'stale', 'late_permit', 'late_dispatch', 'dead_source'):
            with self.subTest(scenario=scenario), TemporaryDirectory() as temp:
                output = Path(temp)
                (output / 'recovery').mkdir()
                operator = {"mode": STICKY_25K_SOAK_MODE, "source": "node-4", "successor": "standby", "cell": "cell-4",
                            "precise_worker_fault": True, "standby_leader_writes": True,
                            "standby_preference_samples": {"before": {"ended_ns": begin - offset - 10}}}
                primary, probe, bot = (Mock(poll=Mock(return_value=None)) for _ in range(3))
                workers = {"node-4": fixture.Worker(primary, "source", "source-metrics"),
                           "standby": fixture.Worker(Mock(), "target", "target-metrics")}
                now = begin - 10
                steps = []

                def clock():
                    return {"monotonic_ns": now - offset, "unix_ns": now}

                def wait(at, *children, precise=False):
                    nonlocal now
                    self.assertTrue(precise)
                    self.assertEqual(children, (bot, probe, primary))
                    steps.append(at)
                    now = at
                    if at == boundary and scenario == 'late_dispatch':
                        now += WORKER_FAULT_MAX_LAG_NS + 1
                    if at == boundary and scenario == 'dead_source':
                        primary.poll.return_value = 1

                def member(*args):
                    nonlocal now
                    self.assertGreater(args[-1], 0)
                    now += 30_000_000
                    return {"incarnation": "standby"}

                def metrics(*args, timeout):
                    nonlocal now
                    self.assertGreater(timeout, 0)
                    now += 20_000_000
                    return b'dwe_world_real_entities 3104\n'

                def grant(path, _probe, _source, *, timeout, poll_seconds):
                    nonlocal now
                    self.assertEqual(path.name, 'fault-permit.json')
                    self.assertEqual((path.parent / 'fault-request').read_text(), nonce + '\n')
                    self.assertGreater(timeout, 0)
                    self.assertLessEqual(poll_seconds, .025)
                    issued = now - offset + 5
                    if scenario == 'stale':
                        issued = boundary - offset - WORKER_FAULT_PREPARE_NS - 1
                    now = boundary if scenario == 'late_permit' else boundary - 110_000_000
                    return {"nonce": nonce, "permit_monotonic_ns": issued}

                timer = SimpleNamespace(time_ns=lambda: now, monotonic_ns=lambda: now - offset)
                with (patch.object(fixture, 'time', timer), patch.object(fixture, 'clock_pair', side_effect=clock),
                      patch.object(fixture, 'wait_for_load_time', side_effect=wait),
                      patch.object(fixture, 'preflight', side_effect=member),
                      patch.object(fixture.capacity, 'fetch_worker_metrics', side_effect=metrics),
                      patch.object(fixture, 'read_nonce', side_effect=grant) as receive):
                    arguments = (output, operator, workers, {}, bot, probe, {"nonce": nonce}, boundary, 2500)
                    if scenario == 'success':
                        actual = fixture.prepare_worker_fault(*arguments)
                    else:
                        with self.assertRaisesRegex(ValueError, "precise Worker fault|does not cover"):
                            fixture.prepare_worker_fault(*arguments)
                    primary.kill.assert_not_called()
                    self.assertEqual(receive.call_count, 1)
                self.assertEqual(steps[0], begin)
                if scenario != 'success':
                    continue
                self.assertEqual(steps, [begin, boundary])
                self.assertEqual(actual, boundary - offset)
                observed = operator['worker_fault_timing']
                permit = {'permit_monotonic_ns': observed['requested_monotonic_ns'] + 5}
                observed['signal_returned'] = {'unix_ns': boundary + 10, 'monotonic_ns': actual + 10}
                evidence = {'offset_samples_ns': [offset], 'fault_started_ns': actual, 'fault_completed_ns': actual + 15}
                leader = {'recovered_monotonic_ns': begin - offset - 20}
                verified = verify.verify_precise_worker_fault(operator, permit, evidence, [start, boundary], leader)
                self.assertEqual(verified['kill_lag_ns'], 0)
                self.assertEqual(verified['kill_lag_upper_bound_ns'], 10)
                self.assertLessEqual(verified['permit_age_ns'], WORKER_FAULT_PREPARE_NS)
                observed['signal_returned']['monotonic_ns'] = actual + 16
                with self.assertRaisesRegex(ValueError, "does not match the loaded clocks"):
                    verify.verify_precise_worker_fault(operator, permit, evidence, [start, boundary], leader)
                observed['signal_returned']['monotonic_ns'] = actual + 10
                observed['prekill']['unix_ns'] -= 1
                with self.assertRaisesRegex(ValueError, "scheduled bounds"):
                    verify.verify_precise_worker_fault(operator, permit, evidence, [start, boundary], leader)

    def test_soak_compaction_replays_every_embedded_etcd_launch_and_retention(self):
        with TemporaryDirectory() as temp, ExitStack() as services:
            root = Path(temp)
            storage = {"backend_mount": temp}
            trials = {1000: None, 1500: 1500}
            for default_or_tuned, batch_limit in trials.items():
                case = root / str(default_or_tuned)
                case.mkdir()
                launches = {}

                @contextmanager
                def process(args, path):
                    launches[path] = args
                    yield object()

                with (patch.object(fixture.capacity, "process", process), patch.object(fixture.capacity, "wait_ready")):
                    fixture.capacity.start_etcd(
                        services, "etcd", case / "backend", case,
                        [f"127.0.0.1:{2900 + i}" for i in range(3)],
                        [f"127.0.0.1:{2950 + i}" for i in range(3)],
                        retention_seconds=30, quota_backend_bytes=6 * (1 << 30),
                        wal_dir=case / "wal" / "voters", compaction_batch_limit=batch_limit,
                    )
                layout = json.loads((case / "etcd-layout.json").read_text())
                self.assertEqual(layout.get("compaction_tuning"), None if batch_limit is None else {"batch_limit": 1500})
                journals = {}
                members = layout["configured_members"]
                self.assertEqual(len(launches), 3)
                for index, (path, args) in enumerate(launches.items()):
                    member = members[index]
                    state = {"cluster-id": "aa", "local-member-id": f"{index + 11:x}"}
                    journal = [{"msg": "Running: ", "args": args},
                               {"msg": "starting local member", **state},
                               {"msg": "starting an etcd server", "advertise-client-urls": [member["client"]],
                                "data-dir": args[args.index("--data-dir") + 1], "wal-dir": member["wal_dir"],
                                "auto-compaction-mode": "periodic", "auto-compaction-retention": "30s",
                                "quota-backend-bytes": 6 * (1 << 30)},
                               *[{"msg": "added member", **state, "added-peer-id": f"{i + 11:x}",
                                  "added-peer-peer-urls": [other["peer"]], "added-peer-is-learner": False}
                                 for i, other in enumerate(members)]]
                    path.write_text("".join(json.dumps(row) + "\n" for row in journal))
                    journals[path] = journal
                def inspect(limit=batch_limit):
                    return verify.verify_membership(case, storage, guarded_motion_v2=True, compaction_batch_limit=limit)
                result = inspect()
                self.assertEqual(len(result["voters"]), 3)
                self.assertEqual(result.get("compaction_tuning"), layout.get("compaction_tuning"))
                if batch_limit is not None:
                    with self.assertRaisesRegex(ValueError, "manifest differ"):
                        inspect(1000)
                    for path, journal in journals.items():
                        initial = path.read_text()
                        settings = journal[0]["args"]
                        index = settings.index("--compaction-batch-limit")
                        self.assertEqual(settings[index + 1], "1500")
                        for original, wrong, pattern in (
                                ('"--compaction-batch-limit", "1500"', '"--experimental-compaction-batch-limit", "1500"',
                                 "native etcd launch disagrees"),
                                ('"auto-compaction-retention": "30s"', '"auto-compaction-retention": "40s"',
                                 "did not retain the guarded V2 durable storage policy")):
                            path.write_text(initial.replace(original, wrong))
                            with self.assertRaisesRegex(ValueError, pattern):
                                inspect()
                        path.write_text(initial)

    def test_soak_requires_the_two_fault_round_recovery(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp) / STICKY_25K_SOAK_MODE
            directory.mkdir()
            (directory / "operator.json").write_text(json.dumps({"mode": STICKY_25K_SOAK_MODE}))
            with self.assertRaisesRegex(ValueError, "requires.*--mmo-round-recovery"):
                driver.run_case(directory / "fixture", directory, STICKY_25K_SOAK_MODE)
            with self.assertRaisesRegex(ValueError, "requires.*--mmo-round-recovery"):
                fixture.run(STICKY_25K_SOAK_MODE, directory, {})
            with self.assertRaisesRegex(ValueError, "requires.*MMO round recovery"):
                verify.verify_case(directory, {})

    def test_advertised_majority_capture_requires_receipt_evidence(self):
        with TemporaryDirectory() as temp:
            directory = Path(temp) / STICKY_25K_SOAK_MODE
            directory.mkdir()
            (directory / "operator.json").write_text(json.dumps({"mode": STICKY_25K_SOAK_MODE}))
            (directory / "leader-fault.json").write_text("{}")
            build = {"sha256": {"etcdctl": "pinned"}, "fixture_sha256": {"loaded_gateway_majority.py": "hashed"}}
            with self.assertRaisesRegex(ValueError, "expected original-voter Gateway receipts"):
                verify.verify_case(directory, build, sticky_motion_pages=True, guarded_motion_v2=True,
                                   leader_first=True, mmo_round_recovery=True)

    def test_soak_cli_enforces_a_complete_offer_by_default(self):
        result = {
            "bot": {
                "requested_rounds": 120, "completed_rounds": 119, "errors": 0, "issues": [],
                "config": {"observers": 1_000},
                "operations": {"observation_frame": {"attempts": 119}, "observe": {"attempts": 119_000}},
            },
            "unaffected_worker_cadence": {"gate": {"failures": []}},
            "worker_progress": {"proof": "ticks_and_motion_during_outage"},
            "recovery_durations_ns": {"client_recovery_upper_bound_ns": 1_000_000},
        }
        with TemporaryDirectory() as temp:
            output = Path(temp) / "verified.json"
            with (patch("sys.argv", ["verify", temp, str(output), STICKY_25K_SOAK_MODE, *FLAGS]),
                  patch.object(verify, "verify_build", return_value={}),
                  patch.object(verify, "verify_case", return_value=result),
                  patch("sys.stderr", new=StringIO()) as errors, redirect_stdout(StringIO())):
                self.assertEqual(verify.main(), 1)
            self.assertIn("incomplete_frame_offer", errors.getvalue())
            self.assertIn("incomplete_observation_offer", errors.getvalue())
            self.assertIn(STICKY_25K_SOAK_MODE, json.loads(output.read_text())["cases"])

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
