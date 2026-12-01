import hashlib
import json
from pathlib import Path, PureWindowsPath
import struct
import subprocess
import sys
import tempfile
from types import SimpleNamespace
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

    def test_i_storage_changes_only_the_formal_wal_path(self):
        ticket = "5a" * 16
        root = ROOT.with_name(f"dwe-native-mmo-formal-10k-t-edges-{ticket}")
        options = {"worker_group": True, "persistent_samplers": True}
        name, prior = native.plan("formal-10k-t-edges", root, **options)
        new_name, colocated = native.plan("formal-10k-t-edges", root, **options, storage_on_i=True)
        self.assertEqual(name, new_name)
        index = colocated["argv"].index("--etcd-wal-root") + 1
        backend, journals = native.placement.i_storage_roots(root)
        self.assertEqual((backend, journals), (PureWindowsPath(f"I:/dwe-native-mmo-backend-{ticket}"),
                                               PureWindowsPath(f"I:/dwe-native-mmo-wal-{ticket}")))
        self.assertEqual(PureWindowsPath(colocated["argv"][index]), journals)
        colocated["argv"][index] = prior["argv"][index]
        self.assertEqual(colocated, prior)
        with self.assertRaisesRegex(ValueError, "requires a T-edge mode"):
            native.plan("formal-10k", root, **options, storage_on_i=True)
        for outside in (ROOT, root.with_name(root.name + ".bak"), PureWindowsPath("D:/Temp") / root.name):
            with self.assertRaisesRegex(ValueError, "scoped T-edge run"):
                native.plan("formal-10k-t-edges", outside, **options, storage_on_i=True)

    def test_h_wal_changes_only_the_formal_wal_path_and_preserves_i_backend(self):
        ticket = "a9" * 16
        root = ROOT.with_name(f"dwe-native-mmo-formal-10k-t-edges-{ticket}")
        options = {"worker_group": True, "persistent_samplers": True}
        name, prior = native.plan("formal-10k-t-edges", root, **options)
        new_name, arm = native.plan("formal-10k-t-edges", root, **options, wal_on_h=True)
        self.assertEqual(name, new_name)
        index = arm["argv"].index("--etcd-wal-root") + 1
        backend, journals = native.placement.i_storage_roots(root, wal_on_h=True)
        self.assertEqual(backend, native.placement.i_storage_roots(root)[0])
        self.assertEqual(journals, PureWindowsPath(f"H:/dwe-native-mmo-wal-{ticket}"))
        self.assertEqual(PureWindowsPath(arm["argv"][index]), journals)
        arm["argv"][index] = prior["argv"][index]
        self.assertEqual(arm, prior)
        with self.assertRaisesRegex(ValueError, "choose a single external WAL placement"):
            native.plan("formal-10k-t-edges", root, **options, storage_on_i=True, wal_on_h=True)

    def test_five_ms_sleep_preserves_both_h_wal_offers_and_reaches_capacity(self):
        fixed = {"worker_group": True, "persistent_samplers": True}
        flag = "--etcd-compaction-sleep-ms"
        for mode, batch in (("smoke-t-edges", None), ("formal-10k-t-edges", 1500)):
            root = ROOT.with_name(f"dwe-native-mmo-{mode}-" + "a" * 32)
            for tagged in (False, True):
                with self.subTest(mode=mode, tagged=tagged):
                    options = {**fixed, "wal_on_h": True, "etcd_native_kv": tagged}
                    name, base = native.plan(mode, root, **options)
                    name2, arm = native.plan(mode, root, **options, compaction_sleep_5ms=True)
                    self.assertEqual(name, name2)
                    expected = {"sleep_ms": 5}
                    if batch is not None:
                        expected["batch_limit"] = batch
                    self.assertEqual(arm["compaction_tuning"], expected)
                    self.assertIs(arm["compaction_sleep_5ms"], True)
                    self.assertEqual(arm["argv"].count(flag), 1)
                    index = arm["argv"].index(flag)
                    self.assertEqual(arm["argv"][index:index+2], [flag, "5"])
                    self.assertEqual(arm["argv"][:index] + arm["argv"][index+2:], base["argv"])
                    layout = {"compaction_tuning": expected, "quota_backend_bytes": native.scaling.QUOTA_BYTES,
                              "auto_compaction": {"mode": "periodic", "retention_seconds": 30}}
                    native.scaling.check_compaction_offer(arm, layout)
                    with self.assertRaisesRegex(ValueError, "differs from the declared fixed offer"):
                        native.scaling.check_compaction_offer({**arm, "argv": [*arm["argv"][:index + 1], "6",
                                                                              *arm["argv"][index + 2:]]}, layout)
                    with tempfile.TemporaryDirectory() as directory, patch.object(capacity, "run_case") as run_case:
                        sandbox = Path(directory)
                        argv = arm["argv"].copy()
                        for option, folder in (("--output", "output"), ("--etcd-wal-root", "wal")):
                            argv[argv.index(option) + 1] = str(sandbox / folder)
                        (sandbox / "wal").mkdir()
                        binaries = {key: sandbox / key for key in native.BINARIES}
                        for binary in binaries.values():
                            binary.touch()
                        capacity.main(argv, prebuilt_binaries=binaries, compaction_sleep_5ms=True,
                                      worker_group=SimpleNamespace(runs_mac_bot=True))
                        args, scenario, workers, _ = run_case.call_args.args
                        self.assertEqual((scenario, workers, args.etcd_members), ("mmo", 8, 3))
                        self.assertEqual((args.etcd_retention_seconds, args.etcd_compaction_batch_limit,
                                          args.etcd_compaction_sleep_ms), (30, batch, 5))
            with self.assertRaisesRegex(ValueError, "requires the H-WAL T-edge"):
                native.plan(mode, root, **fixed, compaction_sleep_5ms=True)

    def test_native_kv_is_the_only_h_wal_offer_change_and_reaches_mmo_config(self):
        root = ROOT.with_name("dwe-native-mmo-formal-10k-t-edges-" + "5a" * 16)
        fixed = {"worker_group": True, "persistent_samplers": True}
        name, base = native.plan("formal-10k-t-edges", root, **fixed, wal_on_h=True)
        name2, candidate = native.plan("formal-10k-t-edges", root, **fixed, wal_on_h=True, etcd_native_kv=True)
        self.assertEqual(name, name2)
        self.assertEqual(candidate["argv"].count("--etcd-native-kv"), 1)
        self.assertEqual({**candidate, "argv": [value for value in candidate["argv"] if value != "--etcd-native-kv"]}, base)
        with self.assertRaisesRegex(ValueError, "requires the H-WAL T-edge"):
            native.plan("formal-10k-t-edges", root, **fixed, etcd_native_kv=True)
        with tempfile.TemporaryDirectory() as directory, patch.object(capacity, "run_case") as run_case:
            sandbox = Path(directory)
            argv = candidate["argv"].copy()
            for flag, name in (("--output", "output"), ("--etcd-wal-root", "wal")):
                argv[argv.index(flag) + 1] = str(sandbox / name)
            (sandbox / "wal").mkdir()
            binaries = {key: sandbox / key for key in native.BINARIES}
            for binary in binaries.values():
                binary.touch()
            capacity.main(argv, prebuilt_binaries=binaries)
            args, scenario, workers, _ = run_case.call_args.args
            self.assertIs(capacity.mesh_config(workers, scenario, args)["etcd_native_kv"], True)
            args.etcd_native_kv = False
            self.assertNotIn("etcd_native_kv", capacity.mesh_config(workers, scenario, args))

    def test_native_kv_build_receipt_and_tagged_executable_are_bound(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            worker = root / "worldd.exe"
            header = b"MZ" + bytes(58) + struct.pack("<I", 64) + b"PE\0\0\x64\x86"
            build_info = (
                f"go1.27.1\npath\tdistributed_world_engine/cmd/worldd\nbuild\tGOOS=windows\n"
                f"build\tGOARCH=amd64\nbuild\tCGO_ENABLED=0\nbuild\tvcs.modified=false\n"
                f"build\tvcs.revision={native.KV_COMMIT}\n"
            ).encode()
            worker.write_bytes(header + build_info)
            with self.assertRaisesRegex(ValueError, "tagged native etcd"):
                native.executable(worker, command="worldd", etcd_native_kv=True)
            worker.write_bytes(header + build_info + b"build\t-tags=etcdgrpc\nbuild\t-trimpath=true\n"
                               b"dep\tgo.etcd.io/etcd/api/v3\tv3.7.1\ndep\tgoogle.golang.org/grpc\tv1.82.1\n")
            native.executable(worker, command="worldd", etcd_native_kv=True)
            with self.assertRaisesRegex(ValueError, "qualified clean Go build"):
                native.executable(worker, command="worldd")
            receipt = root / native.KV_BUILD_RECEIPT
            native.write(receipt, {"commit": native.KV_COMMIT, "worldd_build_flags": native.KV_BUILD_FLAGS,
                                   "worldd_sha256": {"darwin/arm64": "a" * 64, "windows/amd64": native.sha(worker)}})
            checked = native.native_kv_build(receipt, worker, "windows/amd64")
            self.assertEqual(checked["native_kv_build_sha256"], native.sha(receipt))
            with self.assertRaisesRegex(ValueError, "differs from the Worker binary"):
                native.native_kv_build(receipt, worker, "darwin/arm64")

    def test_native_kv_metrics_require_config_and_positive_request_deltas_on_every_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)

            def sample(worker, phase, enabled, exact, writes):
                (case / f"worker-{worker}-{phase}.prom").write_text(
                    f"dwe_world_etcd_native_kv_enabled {enabled}\n"
                    f'dwe_world_etcd_native_kv_requests_total{{operation="exact_read"}} {exact}\n'
                    f'dwe_world_etcd_native_kv_requests_total{{operation="write"}} {writes}\n')

            for i in range(8):
                sample(i, "before", 1, 10, 0)
                sample(i, "after", 1, 21, 5)
            result = {"passed": True, "issues": [], "sha256": {}}
            native.check_native_kv_metrics(case, 8, {"etcd_native_kv": True}, result)
            self.assertTrue(result["passed"])
            self.assertEqual(result["native_kv_requests"]["node-7"], {"exact_read": 11, "write": 5})
            self.assertEqual(len(result["sha256"]), 16)
            sample(7, "after", 0, 9, 0)
            result = {"passed": True, "issues": [], "sha256": {}}
            native.check_native_kv_metrics(case, 8, {}, result)
            self.assertFalse(result["passed"])
            self.assertEqual(len(result["issues"]), 4)

    def test_16k_reports_bind_both_relayed_bot_and_windows_build(self):
        with tempfile.TemporaryDirectory() as folder:
            case = Path(folder)
            report = case / "report.json"
            raw = case / "bot-report.raw.json"
            build = {"commit": native.COMMIT}
            base = {"os": "darwin", "architecture": "arm64", "git_modified": False,
                    "go_version": "go1.27.1", "gomaxprocs": 4}
            report.write_text(json.dumps({**base, "git_commit": native.COMMIT}))
            native.check_bot_report_build(case, build, False)
            candidate = {**base, "git_commit": native.GUARD_HINTS16K_BOT_COMMIT}
            report.write_text(json.dumps({**candidate, "etcd_native_kv": True}))
            raw.write_text(json.dumps(candidate))
            native.check_bot_report_build(case, build, True)
            with self.assertRaisesRegex(ValueError, "Bot build identity"):
                native.check_bot_report_build(case, build, False)
            with self.assertRaisesRegex(ValueError, "Bot build identity"):
                native.check_bot_report_build(case, {"commit": native.GUARD_HINTS16K_BOT_COMMIT}, True)
            for forged in ({**candidate, "git_commit": native.COMMIT},
                           {**candidate, "git_modified": True},
                           {**candidate, "os": "windows"}):
                raw.write_text(json.dumps(forged))
                with self.assertRaisesRegex(ValueError, "preserve the selected 16K Bot"):
                    native.check_bot_report_build(case, build, True)

    def test_all_offers_reach_same_capacity_entry_with_prebuilt_exes(self):
        for mode, workers, entities, actors, duration, compaction, split in (
                ("formal", 8, 100000, 5000, "600s", 1500, False),
                ("formal-10k", 8, 100000, 10000, "600s", 1500, False),
                ("formal-10k", 8, 100000, 10000, "600s", 1500, True),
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
                self.assertEqual(used, {key: str(path.resolve()) for key, path in binaries.items()})
                self.assertIs(run_case.call_args.kwargs["on_etcd_ready"], inspector)
                self.assertEqual(run_case.call_args.kwargs.get("etcd_backend_root"), backend.resolve() if split else None)

    def test_t_edge_formal_verify_arm_composes_layout_sampler_selection_and_compaction(self):
        name, arm = native.plan("formal-10k-t-edges", ROOT, worker_group=True, persistent_samplers=True)
        argv = arm["argv"]
        flag = "--persistent-samplers"
        self.assertEqual(argv[-4:], ["--mmo-t-edge-layout", "--etcd-compaction-batch-limit", "1500", flag])
        retention, quota = native.scaling.RETENTION, native.scaling.QUOTA_BYTES
        voters = [{"name": f"capacity-{i}"} for i in range(3)]
        layout = {"configured_members": voters, "compaction_tuning": {"batch_limit": 1500},
                  "auto_compaction": {"mode": "periodic", "retention_seconds": retention},
                  "quota_backend_bytes": quota}
        startup = {"msg": "starting an etcd server", "auto-compaction-mode": "periodic",
                   "auto-compaction-retention": f"{retention}s", "auto-compaction-interval": f"{retention}s",
                   "quota-backend-bytes": quota}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / name
            case = output / "capacity" / "mmo-8"
            case.mkdir(parents=True)
            for path, value in ((output / "command.json", argv), (case / "report.json", {}),
                                (case / "bot-schedule.json", {}), (case / "etcd-layout.json", layout)):
                native.write(path, value)
            for voter in voters:
                path = case / f"etcd-{voter['name']}.log"
                path.write_text(json.dumps(startup) + "\n")

            def check_launch(_output, captured, expected, *_other):
                self.assertEqual(captured, argv)
                self.assertEqual(expected, argv)
                raise ValueError("reached native storage")

            def verify_arm(candidate):
                return native.scaling.verify_arm(root, name, candidate, {}, wal, native.schedules,
                                                 native_storage=check_launch, native_path=PureWindowsPath)

            with patch.object(wal, "check_cluster", return_value={"members": voters}) as cluster:
                with self.assertRaisesRegex(ValueError, "reached native storage"):
                    verify_arm(arm)
                for invalid in (argv[:-1], [flag, *argv[:-1]], [*argv[:-1], flag, flag],
                                [*argv[:-1], f"{flag}=true", flag]):
                    with self.assertRaisesRegex(ValueError, "persistent sampler flag"):
                        verify_arm({**arm, "argv": invalid})
                with self.assertRaisesRegex(ValueError, "undeclared or duplicate"):
                    verify_arm({key: value for key, value in arm.items() if key != "persistent_samplers"})
                cluster.assert_called_once()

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


if __name__ == "__main__":
    unittest.main()
