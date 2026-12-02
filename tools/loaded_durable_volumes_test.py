from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch
from uuid import UUID

import loaded_durable_volumes as durable
import loaded_recovery_experiment as driver
from loaded_recovery_modes import STICKY_25K_SOAK_MODE
import verify_loaded_recovery as verifier


TOKEN = "dwe-loaded-recovery-" + "1" * 32
OWNER = f"{driver.OWNER}={TOKEN}"
BOOT = "12345678-1234-1234-1234-123456789abc"


class DurableVolumesTest(TestCase):
    def test_capture_reads_linux_mount_root_source_and_readonly(self):
        observed = list(durable.mount_table([
            r"82 64 8:49 /prefix\040directory /bench-data rw,relatime - ext4 /dev/sdd1 rw",
            r"83 64 8:49 /prefix\040directory /bench-wal ro,relatime - ext4 /dev/sdd1 rw",
        ]))
        self.assertEqual(observed[0], {"device": "8:49", "root": "/prefix directory", "target": "/bench-data",
                                       "filesystem": "ext4", "source": "/dev/sdd1", "writable": True})
        self.assertFalse(observed[1]["writable"])
        self.assertEqual(durable.filesystem_path(
            {"path": "/bench-data/etcd", "inode": 45, "mount": observed[0]}).as_posix(), "/prefix directory/etcd")

    def test_selected_host_commands_and_mounts_are_bound_before_run(self):
        with TemporaryDirectory() as scratch:
            scratch = Path(scratch).resolve()
            external, docker, evidence = (scratch / name for name in ("durable", "docker", "evidence"))
            for path in (external, docker, evidence):
                path.mkdir()
            seen, inspected = [], {}

            def witness(path):
                path = Path(path)
                selected = path == external or external in path.parents
                mount = {"device": "8:17" if selected else "8:1", "root": "/", "target": str(external if selected else docker),
                         "filesystem": "ext4", "source": "/dev/sdb1" if selected else "/dev/sda1", "writable": True}
                return {"path": str(path), "inode": path.stat().st_ino, "mount": mount}

            def docker_control(command, *, timeout):
                seen.append(command)
                family = command[1:3]
                if family == ["info", "--format"]:
                    return str(docker)
                name = command[-1]
                if family == ["volume", "create"]:
                    options = dict(command[index + 1].split("=", 1)
                                   for index, argument in enumerate(command) if argument == "--opt")
                    inspected[name] = {"Name": name, "Driver": "local", "Scope": "local", "Labels": {driver.OWNER: TOKEN},
                                       "Mountpoint": str(docker / "volumes" / name / "_data"), "Options": options}
                    self.assertEqual(command, durable.create_command(OWNER, name, options))
                    self.assertTrue(Path(options["device"]).is_dir())
                    return name
                self.assertEqual(family, ["volume", "inspect"])
                return json.dumps([inspected[name]])

            def run_fixture(command, **kwargs):
                self.assertIn(driver.DURABLE_ENTRYPOINT, command)
                self.assertCountEqual(inspected.keys(), [TOKEN + "-wal", TOKEN + "-data"])
                self.assertTrue((evidence / durable.JOURNAL).is_file())
                self.assertEqual(kwargs["timeout"], 1065)
                return SimpleNamespace(returncode=0)

            def cleanup(token, volumes, directory):
                self.assertEqual((token, directory), (TOKEN, evidence))
                self.assertCountEqual(volumes, inspected.keys())
                self.assertTrue((external / (token + "-durable")).is_dir())

            with (patch.object(driver.uuid, "uuid4", return_value=UUID("1" * 32)),
                  patch.object(driver, "check", side_effect=docker_control),
                  patch.object(driver.subprocess, "run", side_effect=run_fixture),
                  patch.object(driver, "cleanup", side_effect=cleanup),
                  patch.object(durable, "witness", side_effect=witness),
                  patch.object(durable, "boot_id", return_value=BOOT)):
                self.assertEqual(driver.run_case(scratch / "fixture", evidence, STICKY_25K_SOAK_MODE,
                                                sticky_motion_pages=True, guarded_motion_v2=True, leader_first=True,
                                                mmo_round_recovery=True, setup_budget_seconds=420, fixture_goarch="amd64",
                                                durable_volume_root=external), 0)
                with self.assertRaisesRegex(ValueError, "different device"):
                    durable.prepare(external, external, TOKEN)
            self.assertEqual(len(seen), 5)
            self.assertEqual(list(external.iterdir()), [])
            journal = verifier.read(evidence / durable.JOURNAL)
            mounted = {}
            for record in journal["volumes"]:
                target, backing = record["target"], record["backing"]
                mounted[target] = {"path": target, "inode": backing["inode"], "mount": {
                    **backing["mount"], "target": target, "root": str(durable.filesystem_path(backing))}}
            storage = {"wal_mount": driver.WAL, "backend_mount": driver.BACKEND, "wal_fs": "ext4", "backend_fs": "ext4",
                       durable.RUNTIME: {"boot_id": BOOT, "mounts": mounted}}
            build = {durable.FIELD: str(external), "fixture_sha256": {"loaded_durable_volumes.py": "a" * 64},
                     "images": {"python": driver.PYTHON}}
            proof = verifier.verify_durable_volumes(evidence, build, {"boot_id": BOOT}, storage, str(external))
            self.assertEqual((proof["external_device"], proof["docker_root_device"]), ("8:17", "8:1"))
            self.assertEqual(set(proof["volumes"]), {driver.WAL, driver.BACKEND})
            with self.assertRaisesRegex(ValueError, "explicit durable volume root"):
                verifier.verify_durable_volumes(evidence, build, {"boot_id": BOOT}, storage, None)
            for key, forged_value in (("device", "8:1"), ("root", "/decoy"), ("filesystem", "btrfs"), ("writable", False)):
                wrong = deepcopy(storage)
                wrong[durable.RUNTIME]["mounts"][driver.WAL]["mount"][key] = forged_value
                with self.assertRaisesRegex(ValueError, "container mount"):
                    verifier.verify_durable_volumes(evidence, build, {"boot_id": BOOT}, wrong, str(external))
            journal["volumes"][0]["inspection"][0]["Options"]["device"] = str(external)
            durable.write(evidence / durable.JOURNAL, journal)
            with self.assertRaisesRegex(ValueError, "owned local bind definition"):
                verifier.verify_durable_volumes(evidence, build, {"boot_id": BOOT}, storage, str(external))

    def test_rejects_wrong_modes_and_external_path_spellings(self):
        self.assertIsNone(durable.volume_root("pilot", None))
        for mode, directory, nocow in (("pilot", "/mnt/ext4", False), (STICKY_25K_SOAK_MODE, "/mnt/ext4", True),
                                       (STICKY_25K_SOAK_MODE, "/", False), (STICKY_25K_SOAK_MODE, "mnt/ext4", False),
                                       (STICKY_25K_SOAK_MODE, "/tmp/../mnt/ext4", False)):
            with self.subTest(mode=mode, directory=directory, nocow=nocow), self.assertRaises(ValueError):
                durable.volume_root(mode, directory, btrfs_nocow=nocow)
