from contextlib import ExitStack, nullcontext
import hashlib
import json
from pathlib import Path, PureWindowsPath
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import capacity
import capacity_windows_native as native
import verify_wal_media as wal


ROOT = PureWindowsPath(r"C:\Users\lab\AppData\Local\Temp\test")


class WindowsNativeCapacityTest(unittest.TestCase):
    def test_portable_python_isolated_path_can_import_sibling_tools(self):
        result = subprocess.run(
            [sys.executable, "-I", "-B", str(Path(native.__file__)), "plan", "--output", str(ROOT)],
            check=True, capture_output=True, text=True, timeout=5,
        )
        self.assertIn("mmo-20hz-2", json.loads(result.stdout)["arms"])

    def test_original_offers_match_their_archives_except_paths(self):
        for mode, name, expected in (
            ("formal", "mmo-20hz-8", "211a7746a3b4bb8e877a8ed0c0eabfc50d964bebd65fd3daec29bfc6555c1788"),
            ("smoke", "mmo-20hz-2", "1f450d844e14c77e61c887407bb26ccda0dfd1a8ed2f007c1ec25e89f871e1ee"),
        ):
            planned_name, arm = native.plan(mode, ROOT)
            self.assertEqual(planned_name, name)
            for flag in ("--output", "--etcd-wal-root"):
                arm["argv"][arm["argv"].index(flag) + 1] = "<native>"
            canonical = json.dumps(arm, sort_keys=True, separators=(",", ":")).encode()
            self.assertEqual(hashlib.sha256(canonical).hexdigest(), expected)

    def test_formal_10k_increases_participants_and_enables_sampled_budget(self):
        name, original = native.plan("formal", ROOT)
        scaled_name, scaled = native.plan("formal-10k", ROOT)
        self.assertEqual(scaled_name, name)
        for flag in ("--movers", "--observers"):
            original["argv"][original["argv"].index(flag) + 1] = "10000"
        flag = "--sticky-motion-sampled-page-guard-budget"
        self.assertEqual(scaled["argv"].count(flag), 1)
        scaled["argv"].remove(flag)
        self.assertEqual(scaled, original)
        counts = dict(zip(scaled["argv"], scaled["argv"][1:]))
        rounds = len(range(0, scaled["duration_seconds"], scaled["round_seconds"]))
        self.assertEqual(rounds, 120)
        self.assertEqual(rounds * int(counts["--movers"]), 1_200_000)
        self.assertEqual(rounds * int(counts["--observers"]), 1_200_000)

    def test_backend75_plan_changes_only_the_explicit_etcd_argument(self):
        original = native.plan("formal-10k", ROOT)
        name, trial = native.plan(native.BACKEND75_MODE, ROOT)
        self.assertEqual(trial.pop("backend_batch_interval_ms"), 75)
        self.assertEqual(trial["argv"][-2:], [capacity.BACKEND_BATCH_INTERVAL_FLAG, "75"])
        trial["argv"] = trial["argv"][:-2]
        self.assertEqual((name, trial), original)

    def test_backend75_launch_adds_one_pair_to_every_synced_voter(self):
        clients = [f"127.0.0.1:{5000+i}" for i in range(3)]
        peers = [f"127.0.0.1:{6000+i}" for i in range(3)]
        with (tempfile.TemporaryDirectory() as directory, patch.object(capacity, "process") as process,
              patch.object(capacity, "wait_ready")):
            output = Path(directory)
            adjusted = []
            for interval in (None, 75):
                process.reset_mock()
                process.side_effect = lambda *_args, **_kwargs: nullcontext(object())
                with ExitStack() as services:
                    capacity.start_etcd(services, "etcd.exe", output / "db", output, clients, peers,
                                        retention_seconds=30, quota_backend_bytes=6442450944, wal_dir=output / "wal",
                                        compaction_batch_limit=1500, backend_batch_interval_ms=interval)
                self.assertEqual(process.call_count, 3)
                layout = json.loads((output / "etcd-layout.json").read_text())
                self.assertEqual(layout.get("backend_batch_interval_ms"), interval)
                commands = [call.args[0] for call in process.call_args_list]
                for i, command in enumerate(commands):
                    self.assertEqual(command[command.index("--name") + 1], f"capacity-{i}")
                    self.assertNotIn("--unsafe-no-fsync", command)
                    if interval is not None:
                        index = command.index(capacity.NATIVE_BACKEND_BATCH_INTERVAL_FLAG)
                        self.assertEqual(command[index:index+2], [capacity.NATIVE_BACKEND_BATCH_INTERVAL_FLAG, "75ms"])
                        self.assertEqual(command[:index] + command[index+2:], adjusted[i])
                    else:
                        self.assertNotIn(capacity.NATIVE_BACKEND_BATCH_INTERVAL_FLAG, command)
                adjusted = commands

    def test_all_offers_reach_same_capacity_entry_with_prebuilt_exes(self):
        for mode, workers, entities, actors, duration, compaction, split in (
                ("formal", 8, 100000, 5000, "600s", 1500, False),
                ("formal-10k", 8, 100000, 10000, "600s", 1500, False),
                ("formal-10k", 8, 100000, 10000, "600s", 1500, True),
                (native.BACKEND75_MODE, 8, 100000, 10000, "600s", 1500, True),
                ("smoke", 2, 128, 16, "15s", None, False)):
            with tempfile.TemporaryDirectory() as directory, patch.object(capacity, "run_case") as run_case:
                root = Path(directory)
                name, arm = native.plan(mode, root)
                (root / name / "wal-root").mkdir(parents=True)
                binaries = {key: root / f"{key}.exe" for key in native.BINARIES}
                for binary in binaries.values():
                    binary.touch()
                inspector = object()
                backend = None
                if split:
                    backend = root / "backend"
                    backend.mkdir()
                with patch.object(capacity.subprocess, "run") as compiler:
                    capacity.main(arm["argv"], prebuilt_binaries=binaries, on_etcd_ready=inspector,
                                  etcd_backend_root=backend)
                    compiler.assert_not_called()
                args, scenario, count, used = run_case.call_args.args
                self.assertEqual((scenario, count, args.entities, args.duration), ("mmo", workers, entities, duration))
                self.assertEqual((args.movers, args.observers), (actors, actors))
                self.assertEqual((args.etcd_members, args.etcd_compaction_batch_limit), (3, compaction))
                self.assertEqual(args.etcd_backend_batch_interval_ms, 75 if mode == native.BACKEND75_MODE else None)
                self.assertEqual(used, {key: str(path.resolve()) for key, path in binaries.items()})
                self.assertIs(run_case.call_args.kwargs["on_etcd_ready"], inspector)
                self.assertEqual(run_case.call_args.kwargs.get("etcd_backend_root"), backend.resolve() if split else None)

    def test_backend75_requires_the_fixed_offer_and_one_override(self):
        _, arm = native.plan(native.BACKEND75_MODE, ROOT)
        argv = arm["argv"]
        weakened = argv.copy()
        weakened[weakened.index("--min-worker-tick-hz") + 1] = "17"
        for invalid in (weakened, argv + [capacity.BACKEND_BATCH_INTERVAL_FLAG, "75"]):
            with patch.object(sys, "stderr"), self.assertRaises(SystemExit):
                capacity.main(invalid)

    def test_formal_10k_evidence_cannot_use_the_original_offer(self):
        name, prior = native.plan("formal", ROOT)
        _, expected = native.plan("formal-10k", ROOT)
        wal_root = str(ROOT / name / "wal-root")
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            native.write(output / "launch-environment.json", {"backend_root": str(ROOT / name / "backend-root")})
            for split in (False, True):
                with self.assertRaisesRegex(ValueError, "differs from the offer"):
                    native.check_native_storage(output, prior["argv"], expected["argv"], {"wal_root": wal_root},
                                                {}, {}, separate_backend=split)

    def test_executable_pin_rejects_linux_or_stale_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "worldd.exe"
            header = b"MZ" + bytes(58) + struct.pack("<I", 64) + b"PE\0\0\x64\x86"
            marker = (
                f"go1.27.1\npath\tdistributed_world_engine/cmd/worldd\nbuild\tGOOS=windows\n"
                f"build\tGOARCH=amd64\nbuild\tCGO_ENABLED=0\n"
                f"build\tvcs.modified=false\nbuild\tvcs.revision={native.COMMIT}\n"
            ).encode()
            path.write_bytes(header + marker)
            native.executable(path, command="worldd")
            path.write_bytes(header + marker.replace(native.COMMIT.encode(), b"older"))
            with self.assertRaisesRegex(ValueError, "qualified clean Go build"):
                native.executable(path, command="worldd")
            path.write_bytes(b"\x7fELF" + bytes(60))
            with self.assertRaisesRegex(ValueError, "is not PE"):
                native.executable(path, command="worldd")

    def test_archive_does_not_extract_other_zip_members(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / native.ETCD_ZIP
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("release/etcd.exe", b"wanted")
                archive.writestr("../../danger", b"ignored")
            with zipfile.ZipFile(path) as archive:
                self.assertEqual(archive.read(native.etcd_archive_member(archive)), b"wanted")
            with zipfile.ZipFile(path, "a") as archive:
                archive.writestr("other/etcd.exe", b"duplicate")
            with zipfile.ZipFile(path) as archive, self.assertRaisesRegex(ValueError, "exactly one"):
                native.etcd_archive_member(archive)

    def test_windows_membership_validates_real_native_paths_and_fsync_flag(self):
        with tempfile.TemporaryDirectory() as directory:
            dest = Path(directory)
            names = [f"capacity-{i}" for i in range(3)]
            endpoints = [f"http://127.0.0.1:{6000+i}" for i in range(3)]
            peers = [f"http://127.0.0.1:{7000+i}" for i in range(3)]
            data_root, wal_root = ROOT / "backend", ROOT / "wal"
            members = [{"name": name, "peer": peers[i], "client": endpoints[i],
                        "wal_dir": str(wal_root / "trial" / name)}
                       for i, name in enumerate(names)]
            layout = {"configured_members": members, "wal_root": str(wal_root)}
            for i, member in enumerate(members):
                data = data_root / "trial" / member["name"]
                identity = {"cluster-id": "cluster", "local-member-id": str(i)}
                rows = [
                    {"msg": "Running: ", "args": ["etcd.exe", "--wal-dir", member["wal_dir"]]},
                    {"msg": "starting local member", **identity},
                    {"msg": "starting an etcd server", "name": member["name"],
                     "advertise-client-urls": [member["client"]], "data-dir": str(data),
                     "initial-cluster-state": "new", "member-initialized": False, "wal-dir": member["wal_dir"],
                     "etcd-version": "3.7.1", "git-sha": "5e7fd0de9"},
                    {"msg": "opened backend db", "path": str(data / "member" / "snap" / "db")},
                    *[{"msg": "added member", **identity, "added-peer-is-learner": False,
                       "added-peer-peer-urls": [peer], "added-peer-id": str(j)}
                      for j, peer in enumerate(peers)],
                ]
                path = dest / f"etcd-{member['name']}.log"
                path.write_text("\n".join(map(json.dumps, rows)) + "\n")
            result = wal.check_cluster(dest, layout, False, native_path=PureWindowsPath)
            self.assertEqual(set(result["members"]), set(names))
            rows[0]["args"].append("--unsafe-no-fsync")
            path.write_text("\n".join(map(json.dumps, rows)) + "\n")
            with self.assertRaisesRegex(ValueError, "WAL sync configuration"):
                wal.check_cluster(dest, layout, False, native_path=PureWindowsPath)

    def test_backend75_requires_an_exact_logged_launch_for_every_windows_voter(self):
        name, arm = native.plan(native.BACKEND75_MODE, ROOT)
        native_root = ROOT / name
        work, journals = native_root / "backend-root", native_root / "wal-root"
        option = capacity.NATIVE_BACKEND_BATCH_INTERVAL_FLAG
        members = []
        for i in range(3):
            voter = f"capacity-{i}"
            members.append({"name": voter, "client": f"http://127.0.0.1:{5000+i}",
                            "peer": f"http://127.0.0.1:{6000+i}", "wal_dir": str(journals / "trial" / voter)})
        retention, quota = native.scaling.RETENTION, native.scaling.QUOTA_BYTES
        layout = {"wal_root": str(journals), "backend_batch_interval_ms": 75,
                  "configured_members": members, "compaction_tuning": arm["compaction_tuning"],
                  "auto_compaction": {"mode": "periodic", "retention_seconds": retention},
                  "quota_backend_bytes": quota}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / name
            case = output / "capacity" / "mmo-8"
            case.mkdir(parents=True)
            native.write(output / "launch-environment.json", {"backend_root": str(work), "gomaxprocs": "4", "etcd_overrides": []})
            native.write(output / "cleaned-storage.json", [str(work), str(journals)])
            native.write(case / "report.json", {"git_commit": native.COMMIT, "git_modified": False,
                                                "go_version": "go1.27.1", "gomaxprocs": 4})
            recorded = {"system": "Windows", "machine": "AMD64", "members": {},
                        **{kind: {"filesystem": "NTFS", "drive": "C:", "serial": 1, "device": 7}
                           for kind in ("backend", "wal")}}
            logs = {}
            for i, member in enumerate(members):
                voter = member["name"]
                backend = work / "trial" / voter
                db = backend / "member" / "snap" / "db"
                wal_root = PureWindowsPath(member["wal_dir"])
                identity = {"cluster-id": "cluster", "local-member-id": str(i)}
                command = [str(ROOT / "bin" / "etcd.exe"), "--wal-dir", str(wal_root), "--compaction-batch-limit", "1500",
                           "--listen-client-urls", member["client"], "--listen-peer-urls", member["peer"],
                           "--auto-compaction-mode", "periodic", "--auto-compaction-retention", "30s",
                           "--quota-backend-bytes", "6442450944", option, "75ms"]
                rows = [{"msg": "Running: ", "args": command}, {"msg": "starting local member", **identity},
                        {"msg": "starting an etcd server", "name": voter, "advertise-client-urls": [member["client"]],
                         "data-dir": str(backend), "wal-dir": str(wal_root), "initial-cluster-state": "new",
                         "member-initialized": False, "etcd-version": "3.7.1", "git-sha": native.ETCD_VERSION["Git SHA"],
                         "auto-compaction-mode": "periodic", "auto-compaction-retention": f"{retention}s",
                         "auto-compaction-interval": f"{retention}s", "quota-backend-bytes": quota},
                        {"msg": "opened backend db", "path": str(db)},
                        *[{"msg": "added member", **identity, "added-peer-is-learner": False,
                           "added-peer-peer-urls": [other["peer"]], "added-peer-id": str(j)}
                          for j, other in enumerate(members)]]
                path = case / f"etcd-{voter}.log"
                path.write_text("\n".join(map(json.dumps, rows)) + "\n")
                logs[voter] = (path, rows)
                recorded["members"][voter] = {"db": {"path": str(db), "device": 7, "inode": i*2+1, "size": 10},
                                                "wal": [{"path": str(wal_root / "file.wal"), "device": 7,
                                                         "inode": i*2+2, "size": 10}]}
            native.write(output / "storage-layout.json", recorded)
            membership = wal.check_cluster(case, layout, False, native_path=PureWindowsPath)

            def checked(layout=layout):
                return native.check_native_storage(output, arm["argv"], arm["argv"], layout, membership,
                                                   {"commit": native.COMMIT}, backend_batch_interval_ms=75)

            self.assertEqual(checked(), recorded)
            native.write(output / "command.json", arm["argv"])
            native.write(case / "bot-schedule.json", {})
            native.write(case / "etcd-layout.json", layout)
            (output / "capacity.exit").write_text("0\n")

            def verify_arm(candidate):
                storage = native.partial(native.check_native_storage, backend_batch_interval_ms=75)
                return native.scaling.verify_arm(root, name, candidate, {"commit": native.COMMIT}, wal,
                                                 native.schedules, native_storage=storage,
                                                 native_path=PureWindowsPath)

            # Exercise the composed verifier through real argv, log, and storage checks.
            # The schedule sentinel marks the next phase of the verifier.
            with patch.object(native.schedules, "summarize_bot_schedule", side_effect=ValueError("schedule sentinel")):
                with self.assertRaisesRegex(ValueError, "schedule sentinel"):
                    verify_arm(arm)
                argv = arm["argv"]
                invalid = (argv[:-2], argv[:-1] + ["100"], argv[:-4] + argv[-2:] + argv[-4:-2],
                           argv[:-2] + [f"{capacity.BACKEND_BATCH_INTERVAL_FLAG}=75"] + argv[-2:])
                for candidate in invalid:
                    with self.subTest(last_args=candidate[-6:]), self.assertRaisesRegex(ValueError, "etcd backend batch"):
                        verify_arm({**arm, "argv": candidate})
                misplaced = {key: value for key, value in arm.items() if key != "backend_batch_interval_ms"}
                with self.assertRaisesRegex(ValueError, "undeclared or duplicate"):
                    verify_arm(misplaced)
            with self.assertRaisesRegex(ValueError, "layout differs"):
                checked({**layout, "backend_batch_interval_ms": 100})
            for voter, (path, rows) in logs.items():
                with self.subTest(voter=voter):
                    original = rows[0]["args"]
                    for invalid in (original[:-2], original[:-1] + ["100ms"], original + ["--experimental-backend-batch-interval=75ms"]):
                        rows[0]["args"] = invalid
                        path.write_text("\n".join(map(json.dumps, rows)) + "\n")
                        with self.assertRaisesRegex(ValueError, f"{voter} did not launch"):
                            checked()
                    rows[0]["args"] = original
                    path.write_text("\n".join(map(json.dumps, rows)) + "\n")


if __name__ == "__main__":
    unittest.main()
