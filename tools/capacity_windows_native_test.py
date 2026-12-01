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

    def test_no_motion_proof_removes_only_the_scalar_flag(self):
        name, control = native.plan("formal-10k", ROOT)
        treated_name, treated = native.plan("formal-10k-no-motion-proof", ROOT)
        self.assertEqual(native.COMMIT, "bdd4b3bf372a90ae5637b3e575fbf9ffc9b64e15")
        self.assertEqual(treated_name, name)
        self.assertEqual(control["argv"].count("--durable-motion-ack-velocity"), 1)
        control["argv"].remove("--durable-motion-ack-velocity")
        self.assertEqual(treated, control)
        self.assertIn("--sticky-motion-ack-roster-stamp", treated["argv"])

    def test_all_offers_reach_same_capacity_entry_with_prebuilt_exes(self):
        for mode, workers, entities, actors, duration, compaction, split in (
                ("formal", 8, 100000, 5000, "600s", 1500, False),
                ("formal-10k", 8, 100000, 10000, "600s", 1500, False),
                ("formal-10k", 8, 100000, 10000, "600s", 1500, True),
                ("formal-10k-no-motion-proof", 8, 100000, 10000, "600s", 1500, False),
                ("formal-10k-no-motion-proof", 8, 100000, 10000, "600s", 1500, True),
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
                self.assertEqual((args.tick_hz, args.min_worker_tick_hz, args.round_interval), (20, 18, "5s"))
                self.assertEqual(args.durable_motion_ack_velocity, mode != "formal-10k-no-motion-proof")
                self.assertTrue(args.sticky_motion_ack_roster_stamp)
                self.assertEqual(used, {key: str(path.resolve()) for key, path in binaries.items()})
                self.assertIs(run_case.call_args.kwargs["on_etcd_ready"], inspector)
                self.assertEqual(run_case.call_args.kwargs.get("etcd_backend_root"), backend.resolve() if split else None)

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

    def test_no_motion_proof_requires_before_and_after_worker_evidence(self):
        markers = ("dwe_world_work_roster_ack_enabled 1\n"
                   "dwe_world_motion_tick_velocity_limit 28\n")
        proof = 'dwe_world_motion_ack_velocity_total{outcome="hit"} 0\n'
        with tempfile.TemporaryDirectory() as directory:
            case = Path(directory)
            for worker in range(8):
                for phase in ("before", "after"):
                    (case / f"worker-{worker}-{phase}.prom").write_text(markers)
            native.check_motion_proof_disabled(case, {}, 8)
            native.check_motion_proof_disabled(case, {"durable_motion_ack_velocity": False}, 8)
            for invalid in (True, 0):
                with self.assertRaisesRegex(ValueError, "still declares"):
                    native.check_motion_proof_disabled(case, {"durable_motion_ack_velocity": invalid}, 8)
            for phase in ("before", "after"):
                target = case / f"worker-7-{phase}.prom"
                target.write_text(markers + proof)
                with self.assertRaisesRegex(ValueError, rf"worker-7-{phase}.*still exposes"):
                    native.check_motion_proof_disabled(case, {}, 8)
                target.write_text(markers + "# TYPE dwe_world_motion_ack_velocity_total counter\n")
                with self.assertRaisesRegex(ValueError, "still exposes"):
                    native.check_motion_proof_disabled(case, {}, 8)
                target.write_text("")
                with self.assertRaisesRegex(ValueError, "requires exactly one"):
                    native.check_motion_proof_disabled(case, {}, 8)
                target.write_text(markers)
            (case / "worker-0-after.prom").unlink()
            with self.assertRaises(FileNotFoundError):
                native.check_motion_proof_disabled(case, {}, 8)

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
