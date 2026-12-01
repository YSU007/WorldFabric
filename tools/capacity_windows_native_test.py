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

    def test_formal_offer_matches_archived_3075f41_offer_except_paths(self):
        name, arm = native.plan("formal", ROOT)
        self.assertEqual(name, "mmo-20hz-8")
        for flag in ("--output", "--etcd-wal-root"):
            arm["argv"][arm["argv"].index(flag) + 1] = "<native>"
        canonical = json.dumps(arm, sort_keys=True, separators=(",", ":")).encode()
        self.assertEqual(hashlib.sha256(canonical).hexdigest(),
                         "211a7746a3b4bb8e877a8ed0c0eabfc50d964bebd65fd3daec29bfc6555c1788")

    def test_both_offers_reach_same_capacity_entry_with_prebuilt_exes(self):
        for mode, workers, entities, duration, compaction in (
                ("formal", 8, 100000, "600s", 1500), ("smoke", 2, 128, "15s", None)):
            with tempfile.TemporaryDirectory() as directory, patch.object(capacity, "run_case") as run_case:
                root = Path(directory)
                name, arm = native.plan(mode, root)
                (root / name / "wal-root").mkdir(parents=True)
                binaries = {key: root / f"{key}.exe" for key in native.BINARIES}
                for binary in binaries.values():
                    binary.touch()
                inspector = object()
                with patch.object(capacity.subprocess, "run") as compiler:
                    capacity.main(arm["argv"], prebuilt_binaries=binaries, on_etcd_ready=inspector)
                    compiler.assert_not_called()
                args, scenario, count, used = run_case.call_args.args
                self.assertEqual((scenario, count, args.entities, args.duration), ("mmo", workers, entities, duration))
                self.assertEqual((args.etcd_members, args.etcd_compaction_batch_limit), (3, compaction))
                self.assertEqual(used, {key: str(path.resolve()) for key, path in binaries.items()})
                self.assertIs(run_case.call_args.kwargs["on_etcd_ready"], inspector)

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
