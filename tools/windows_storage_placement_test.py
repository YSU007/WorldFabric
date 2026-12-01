from copy import deepcopy
import json
from pathlib import Path, PureWindowsPath
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import capacity
import capacity_windows_native as native
import windows_storage_placement as placement


I_ROOT = PureWindowsPath("I:/dwe-native-mmo-backend-abc123")
C_ROOT = PureWindowsPath("C:/Users/lab/AppData/Local/Temp/dwe-trial")
I_STORAGE_OUTPUT = C_ROOT.with_name("dwe-native-mmo-formal-10k-t-edges-" + "a" * 32)
MEMBERS = ("capacity-0", "capacity-1", "capacity-2")


def placement_evidence():
    return {
        "disks": {
            drive: {"disk_number": number, "partition_number": 1, "filesystem": "NTFS",
                    "bus": "NVMe", "read_only": False}
            for drive, number in (("C:", 3), ("I:", 0))
        },
        "acls": {
            drive: {"protected": True, "rules": [{
                "current_user": True, "inherited": False, "rights": placement.FULL_CONTROL,
                "access": 0, "inheritance": 3, "propagation": 0,
            }]}
            for drive in ("C:", "I:")
        },
        "volumes": {
            drive: {"drive": drive, "filesystem": "NTFS", "device": number, "serial": number}
            for drive, number in (("C:", 304), ("I:", 701))
        },
    }


def h_disk_evidence():
    size = 1_000_204_886_016
    return {
        "disk_number": 2, "partition_number": 1, "filesystem": "NTFS", "bus": "RAID", "read_only": False,
        "size_bytes": size, "boot": False, "system": False, "offline": False, "volume_health": "Healthy",
        "physical_matches": 1,
        "physical": {"device_id": "2", "media_type": "SSD", "health": "Healthy", "bus": "RAID", "size_bytes": size},
    }


class SeparateBackendTest(unittest.TestCase):
    def test_output_can_only_target_a_fresh_direct_test_directory(self):
        placement.require_backend_path(I_ROOT)
        for path in ("C:/dwe-native-mmo-backend-abc", "I:/user", "I:/misc/dwe-native-mmo-backend-abc",
                     "I:/../dwe-native-mmo-backend-abc", "I:dwe-native-mmo-backend-abc",
                     "//host/share/dwe-native-mmo-backend-abc", "I:/dwe-native-mmo-backend-abc."):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "new I:/"):
                placement.require_backend_path(PureWindowsPath(path))
        with (tempfile.TemporaryDirectory() as existing,
              patch.dict(native.os.environ, {"SystemRoot": "C:/Windows"}),
              patch.object(native.subprocess, "check_output", return_value='"lab","S-1-5-123"'),
              patch.object(native.subprocess, "run") as modify_acl):
            with self.assertRaises(FileExistsError):
                native.private_output(Path(existing))
            modify_acl.assert_not_called()

    def test_directory_rejects_reparse_points_and_redirects(self):
        directory = Mock()
        directory.lstat.return_value = SimpleNamespace(
            st_mode=stat.S_IFDIR, st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT,
        )
        with self.assertRaisesRegex(ValueError, "without reparse"):
            placement.require_real_directory(directory)
        directory.lstat.return_value.st_file_attributes = 0
        directory.resolve.return_value = directory
        placement.require_real_directory(directory)
        directory.resolve.return_value = "different"
        with self.assertRaisesRegex(ValueError, "without reparse"):
            placement.require_real_directory(directory)

    def test_disks_and_access_proofs_are_fail_closed(self):
        proof = placement_evidence()
        placement.validate_disks(proof["disks"])
        placement.validate_acls(proof["acls"])
        proof["disks"]["I:"]["disk_number"] = proof["disks"]["C:"]["disk_number"]
        with self.assertRaisesRegex(ValueError, "separate physical disks"):
            placement.validate_disks(proof["disks"])
        proof["acls"]["I:"]["rules"].append({"current_user": False})
        with self.assertRaisesRegex(ValueError, "only the current account"):
            placement.validate_acls(proof["acls"])

    def test_only_the_etcd_data_dir_moves_and_final_observation_precedes_cleanup(self):
        class StopBeforeWorker(Exception):
            pass

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            name, arm = native.plan("smoke", root)
            c_temp, i_backend = root / "c-temp", root / "i-backend"
            c_temp.mkdir()
            i_backend.mkdir()
            (root / name / "wal-root").mkdir(parents=True)
            binaries = {key: root / f"{key}.exe" for key in native.BINARIES}
            for binary in binaries.values():
                binary.touch()
            order = []
            captured = {}

            def start_etcd(services, binary, backend, dest, clients, peers, **kwargs):
                self.assertEqual(backend.parent, i_backend)
                self.assertEqual(kwargs["wal_dir"].parent, root / name / "wal-root")
                captured["backend"] = backend
                services.callback(order.append, "stop etcd")
                return [f"http://{address}" for address in clients]

            def observe(backend, wal_root, dest):
                self.assertEqual(backend, captured["backend"])
                order.append("ready")

                def final():
                    self.assertTrue(backend.is_dir() and wal_root.is_dir())
                    order.append("final files")

                return final

            def start_worker(command, path, **options):
                config = Path(command[command.index("-mesh") + 1])
                self.assertEqual(config.parent.parent, c_temp)
                self.assertTrue(config.is_file())
                self.assertEqual(sorted(i_backend.iterdir()), [captured["backend"]])
                order.append("start worker")
                raise StopBeforeWorker

            with (patch.object(capacity.tempfile, "tempdir", str(c_temp)),
                  patch.object(capacity, "addresses", side_effect=lambda count: [f"127.0.0.1:{5000+i}" for i in range(count)]),
                  patch.object(capacity, "start_etcd", side_effect=start_etcd),
                  patch.object(capacity, "process", side_effect=start_worker),
                  self.assertRaises(StopBeforeWorker)):
                capacity.main(arm["argv"], prebuilt_binaries=binaries, on_etcd_ready=observe, etcd_backend_root=i_backend)
            self.assertEqual(order, ["ready", "start worker", "final files", "stop etcd"])
            self.assertEqual(list(i_backend.iterdir()), [])

    def test_verifier_requires_both_matching_physical_snapshots_and_keeps_wal_on_c(self):
        self.check_storage_evidence(colocated=False)

    def test_verifier_accepts_same_i_device_and_rejects_unproved_roots_or_reused_files(self):
        self.check_storage_evidence(colocated=True)

    def test_verifier_binds_h_wal_files_to_the_independent_raid_ssd(self):
        self.check_storage_evidence(colocated=False, wal_on_h=True)

    def check_storage_evidence(self, *, colocated, wal_on_h=False):
        external_wal = colocated or wal_on_h
        root = I_STORAGE_OUTPUT if external_wal else C_ROOT
        if external_wal:
            name, arm = native.plan("formal-10k-t-edges", root, worker_group=True, persistent_samplers=True,
                                    storage_on_i=colocated, wal_on_h=wal_on_h)
            data_root, wal_root = placement.i_storage_roots(root, wal_on_h=wal_on_h)
        else:
            name, arm = native.plan("smoke", root)
            data_root, wal_root = I_ROOT, root / name / "wal-root"
        argv = arm["argv"]
        work_root = root / name / "backend-root"
        layout = {"wal_root": str(wal_root), "configured_members": []}
        membership = {"members": {}}
        proof = placement_evidence()
        if external_wal:
            proof["acls"] = {
                role: deepcopy(proof["acls"][drive]) for role, drive in
                (("output", "C:"), ("backend", "I:"), ("wal", "I:"))
            }
            proof["roots"] = {"output": str(root), "backend": str(data_root), "wal": str(wal_root)}
        if wal_on_h:
            proof["disks"]["H:"] = h_disk_evidence()
            proof["volumes"]["H:"] = {"drive": "H:", "filesystem": "NTFS", "device": 902, "serial": 902}
        storage = {"system": "Windows", "machine": "AMD64", "placement": proof,
                   "backend": proof["volumes"]["I:"], "wal": proof["volumes"][wal_root.drive], "members": {}}
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            case = output / "capacity" / f"mmo-{arm['workers']}"
            case.mkdir(parents=True)
            for index, member in enumerate(MEMBERS):
                db_parent, wal_parent = data_root / "temp" / member, wal_root / "temp" / member
                client, peer = f"http://127.0.0.1:{5000+index}", f"http://127.0.0.1:{6000+index}"
                layout["configured_members"].append({"name": member, "client": client, "peer": peer})
                membership["members"][member] = {
                    "data_dir": str(db_parent), "wal_dir": str(wal_parent),
                    "etcd_version": "3.7.1", "etcd_git_sha": "5e7fd0d",
                }
                storage["members"][member] = {
                    "db": {"path": str(db_parent / "member" / "snap" / "db"), "device": 701, "inode": index + 1, "size": 512},
                    "wal": [{"path": str(wal_parent / "fresh.wal"), "device": storage["wal"]["device"],
                             "inode": index + 1 + len(MEMBERS), "size": 128}],
                }
                command = [str(root / "bin" / "etcd.exe"), "--listen-client-urls", client,
                           "--listen-peer-urls", peer, "--auto-compaction-mode", "periodic",
                           "--auto-compaction-retention", "30s", "--quota-backend-bytes", "6442450944"]
                (case / f"etcd-{member}.log").write_text(json.dumps({"msg": "Running: ", "args": command}) + "\n")
            native.write(case / "report.json", {"git_commit": native.COMMIT, "git_modified": False,
                                                "go_version": "go1.27.1", "gomaxprocs": 4})
            native.write(output / "launch-environment.json", {"backend_root": str(data_root), "work_root": str(work_root),
                                                              "gomaxprocs": "4", "etcd_overrides": []})
            native.write(output / "cleaned-storage.json", [str(work_root), str(wal_root), str(data_root)])
            native.write(output / "storage-layout.json", storage)
            native.write(output / "storage-layout-after.json", storage)
            args = (output, argv, argv, layout, membership, {"commit": native.COMMIT})
            options = {"separate_backend": not external_wal, "storage_on_i": colocated, "wal_on_h": wal_on_h}
            native.check_native_storage(*args, **options)
            with self.assertRaisesRegex(ValueError, "separate backend"):
                native.check_native_storage(*args)
            changed = deepcopy(storage)
            changed["members"]["capacity-0"]["wal"][0]["device"] = 304 if external_wal else 701
            (output / "storage-layout-after.json").write_text(json.dumps(changed))
            with self.assertRaisesRegex(ValueError, "missing or shared NTFS"):
                native.check_native_storage(*args, **options)
            if colocated:
                changed = deepcopy(storage)
                changed["members"]["capacity-0"]["wal"][0]["inode"] = changed["members"]["capacity-0"]["db"]["inode"]
                (output / "storage-layout-after.json").write_text(json.dumps(changed))
                with self.assertRaisesRegex(ValueError, "missing or shared NTFS"):
                    native.check_native_storage(*args, **options)
                for category, key, bad, error in (
                    ("disks", "I:", {**proof["disks"]["I:"], "disk_number": 9}, "measured I: disk 0"),
                    ("acls", "wal", {**proof["acls"]["wal"], "protected": False}, "protected ACL"),
                    ("roots", "wal", str(data_root), "root identities differ"),
                ):
                    changed = deepcopy(storage)
                    changed["placement"][category][key] = bad
                    for filename in ("storage-layout.json", "storage-layout-after.json"):
                        (output / filename).write_text(json.dumps(changed))
                    with self.subTest(category=category), self.assertRaisesRegex(ValueError, error):
                        native.check_native_storage(*args, **options)
            if wal_on_h:
                for category, key, bad, error in (
                    ("disks", "H:", {**h_disk_evidence(), "physical_matches": 2}, "unique matching"),
                    ("disks", "H:", {**h_disk_evidence(), "system": True}, "non-system"),
                    ("disks", "H:", {**h_disk_evidence(), "disk_number": 3}, "distinct lab disks"),
                    ("disks", "H:", {**h_disk_evidence(), "physical": {**h_disk_evidence()["physical"], "media_type": "HDD"}},
                     "healthy physical SSD"),
                    ("volumes", "H:", {**proof["volumes"]["H:"], "device": proof["volumes"]["I:"]["device"]},
                     "different devices"),
                    ("acls", "wal", {**proof["acls"]["wal"], "protected": False}, "protected ACL"),
                ):
                    changed = deepcopy(storage)
                    changed["placement"][category][key] = bad
                    for filename in ("storage-layout.json", "storage-layout-after.json"):
                        (output / filename).write_text(json.dumps(changed))
                    with self.subTest(category=category, error=error), self.assertRaisesRegex(ValueError, error):
                        native.check_native_storage(*args, **options)


if __name__ == "__main__":
    unittest.main()
