import argparse
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity
import capacity_scaling as scaling
import verify_wal_media as verify
import wal_media_experiment as wal


class CapacityScalingTest(unittest.TestCase):
    def plan(self, *extra):
        return self.matrix_plan(*extra)["arms"]

    def matrix_plan(self, *extra):
        parser = argparse.ArgumentParser()
        scaling.offer_arguments(parser)
        options = parser.parse_args(["--source", ".", "--tick-hz", "10", "20", "30",
                                     "--mmo-distribution", "walk", *extra])
        return scaling.make_plan(options, wal)

    def test_large_mmo_preserves_fixed_workload_and_tick_gates(self):
        arms = self.plan("--profiles", "mmo", "--workers", "8", "--mmo-entities", "100000",
                         "--mmo-movers", "5000", "--mmo-observers", "5000",
                         "--mmo-setup-budget-seconds", "1200")
        args = arms["mmo-20hz-8"]["argv"]
        options = dict(zip(args, args[1:]))
        self.assertEqual([options[x] for x in ("--entities", "--movers", "--observers")],
                         ["100000", "5000", "5000"])
        self.assertEqual([options[x] for x in ("--timeout", "--duration", "--round-interval",
                                                "--min-worker-tick-hz")], ["1320", "120s", "5s", "18"])

    def test_guarded_v2_uses_existing_layout_for_the_large_shape(self):
        arms = self.plan("--profiles", "mmo", "--workers", "8", "--mmo-entities", "100000",
                         "--mmo-movers", "5000", "--mmo-observers", "5000",
                         "--mmo-motion-storage", "guarded-v2")
        args = arms["mmo-20hz-8"]["argv"]
        self.assertIn("--sticky-motion-page-wire-v2", args)
        self.assertIn("--sticky-motion-tick-velocity", args)
        self.assertNotIn("--fused-work-tick-read", args)
        self.assertNotIn("--sticky-motion-marker-prefetch", args)
        self.assertEqual(dict(zip(args, args[1:]))["--entities"], "100000")

    def test_large_guard_batches_are_explicit_and_preserve_gates(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2")
        regular = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-large-page-guard-batch")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-large-page-guard-batch"
        self.assertNotIn(flag, regular)
        self.assertIn(flag, candidate)
        self.assertEqual([arg for arg in candidate if arg != flag], regular)

    def test_physical_pages_and_sparse_projection_preserve_gates(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch")
        regular = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-wide-pages", "--mmo-sparse-projection",
                              "--mmo-scalar-cold-inventory", "--mmo-roster-stamp",
                              "--mmo-cold-velocity-batch", "--mmo-guarded-stop-batch",
                              "--mmo-guarded-velocity-precheck")["mmo-20hz-8"]["argv"]
        added = {"--sticky-motion-wide-pages", "--durable-sparse-projection",
                 "--sticky-motion-scalar-cold-inventory", "--sticky-motion-roster-stamp",
                 "--sticky-motion-cold-velocity-batch", "--sticky-motion-guarded-stop-batch",
                 "--sticky-motion-guarded-velocity-precheck"}
        self.assertTrue(added.issubset(candidate))
        self.assertEqual([arg for arg in candidate if arg not in added], regular)

    def test_larger_tick_velocity_limit_is_an_explicit_wide_arm_option(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-tick-velocity-limit", "24")["mmo-20hz-8"]["argv"]
        key = "--sticky-motion-tick-velocity-limit"
        self.assertNotIn(key, ordinary)
        i = candidate.index(key)
        self.assertEqual(candidate[i + 1], "24")
        self.assertEqual(candidate[:i] + candidate[i+2:], ordinary)

    def test_watch_floor_preserves_the_same_offer(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages", "--mmo-roster-stamp", "--mmo-marker-watch")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-roster-watch-floor")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-roster-watch-floor"
        self.assertNotIn(flag, ordinary)
        self.assertEqual([value for value in candidate if value != flag], ordinary)

    def test_leader_write_changes_only_its_mmo_routing_option(self):
        extra = ("--profiles", "mmo", "--workers", "8")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-leader-write")["mmo-20hz-8"]["argv"]
        flag = "--etcd-leader-write-preference"
        self.assertIn("--etcd-leader-read-preference", ordinary)
        self.assertNotIn(flag, ordinary)
        self.assertEqual([value for value in candidate if value != flag], ordinary)

    def test_acknowledged_roster_stamp_preserves_the_same_offer(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages", "--mmo-roster-stamp")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-ack-roster-stamp")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-ack-roster-stamp"
        self.assertNotIn(flag, ordinary)
        self.assertEqual([value for value in candidate if value != flag], ordinary)

    def test_sharded_cold_roster_preserves_the_offer_and_reaches_worker_and_report(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages", "--mmo-roster-stamp")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-sharded-cold-roster")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-sharded-cold-roster"
        self.assertNotIn(flag, ordinary)
        self.assertIn(flag, candidate)
        self.assertEqual([value for value in candidate if value != flag], ordinary)
        key = "sticky_motion_sharded_cold_roster"
        opts = argparse.Namespace(sticky_motion_sharded_cold_roster=True, compare_motion_pages=True,
                                  world_size=4096, chunk_size=16, tick_hz=20)
        settings = capacity.mesh_config(8, "mmo", opts)
        self.assertTrue(settings[key])
        self.assertNotIn(key, capacity.mesh_config(8, "slg", opts))
        self.assertTrue(capacity.motion_page_report(opts, settings)[key])

    def test_cold_guard_rebase_preserves_the_offer_and_reaches_worker_and_report(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages", "--mmo-roster-stamp",
                 "--mmo-ack-roster-stamp", "--mmo-cold-velocity-batch")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-cold-guard-rebase")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-cold-guard-rebase"
        self.assertNotIn(flag, ordinary)
        self.assertIn(flag, candidate)
        self.assertEqual([value for value in candidate if value != flag], ordinary)
        key = "sticky_motion_cold_guard_rebase"
        opts = argparse.Namespace(sticky_motion_cold_guard_rebase=True, compare_motion_pages=True,
                                  world_size=4096, chunk_size=16, tick_hz=20)
        settings = capacity.mesh_config(8, "mmo", opts)
        self.assertTrue(settings[key])
        self.assertNotIn(key, capacity.mesh_config(8, "slg", opts))
        self.assertTrue(capacity.motion_page_report(opts, settings)[key])

    def test_exact_gauge_rejects_duplicate_series(self):
        metric = "dwe_world_motion_page_width"
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "worker-0-before.prom"
            path.write_text(f"# TYPE {metric} gauge\n{metric} 512\n")
            self.assertEqual(scaling.exact_gauge(path, metric), 512)
            with path.open("a") as metrics:
                metrics.write(f"{metric} 128\n")
            with self.assertRaises(ValueError):
                scaling.exact_gauge(path, metric)

    def test_warm_velocity_plan_reuse_changes_only_its_offer_option(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-guarded-velocity-precheck")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-guarded-velocity-plan-reuse")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-guarded-velocity-plan-reuse"
        self.assertNotIn(flag, ordinary)
        self.assertEqual(candidate.count(flag), 1)
        self.assertEqual([value for value in candidate if value != flag], ordinary)
        key = "sticky_motion_guarded_velocity_plan_reuse"
        opts = argparse.Namespace(sticky_motion_guarded_velocity_plan_reuse=True, compare_motion_pages=True,
                                  world_size=4096, chunk_size=16, tick_hz=20)
        settings = capacity.mesh_config(8, "mmo", opts)
        self.assertTrue(settings[key])
        self.assertNotIn(key, capacity.mesh_config(8, "slg", opts))
        self.assertTrue(capacity.motion_page_report(opts, settings)[key])

    def test_variation_is_limited_to_worker_count_at_each_offer(self):
        arms = self.plan()
        self.assertEqual(len(arms), 24)
        normalized = {}
        for arm in arms.values():
            argv = arm["argv"].copy()
            options = dict(zip(argv, argv[1:]))
            self.assertEqual(options["--etcd-members"], "3")
            self.assertEqual(options["--etcd-retention-seconds"], "30")
            self.assertEqual(options["--workers"], str(arm["workers"]))
            self.assertEqual(options["--tick-hz"], str(arm["tick_hz"]))
            self.assertEqual(options["--min-worker-tick-hz"], str(arm["tick_hz"] * 9 // 10))
            argv[argv.index("--workers") + 1] = "<worker-count>"
            key = arm["profile"], arm["tick_hz"]
            self.assertEqual(normalized.setdefault(key, argv), argv)

    def test_nocow_changes_only_the_declared_storage_fixture(self):
        offer = ("--profiles", "mmo", "--workers", "8", "--mmo-seconds", "600", "--mmo-entities", "100000",
                 "--mmo-movers", "5000", "--mmo-observers", "5000", "--mmo-motion-storage", "guarded-v2")
        ordinary, nocow = self.matrix_plan(*offer), self.matrix_plan(*offer, "--btrfs-nocow")
        self.assertEqual(ordinary["fixture"], scaling.ORDINARY_FIXTURE)
        self.assertEqual(nocow["fixture"], scaling.BTRFS_NOCOW_FIXTURE)
        self.assertEqual(ordinary["arms"], nocow["arms"])

    def test_nocow_launch_and_mount_evidence_use_the_existing_verifier(self):
        def check(argv, **_):
            if argv[:3] == ["docker", "volume", "create"]:
                return argv[-1]
            self.assertEqual(argv[:3], ["docker", "volume", "rm"])
            return "\n".join(argv[3:])

        arm = self.plan("--btrfs-nocow")["mmo-20hz-8"]
        with TemporaryDirectory() as scratch:
            root = Path(scratch)
            fixture = root / "fixture"
            fixture.mkdir()
            (fixture / "mounts.py").write_text(wal.MOUNTS)
            output = root / "mmo-20hz-8"
            with patch.object(wal, "check", side_effect=check):
                with patch.object(scaling.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)):
                    scaling.run_arm(wal, fixture, output, arm["argv"], btrfs_nocow=True)
            command = verify.read(output / "command.json")
            token = command[command.index("--name") + 1]
            self.assertRegex(token, r"^dwe-wal-[0-9a-f]{32}$")
            self.assertEqual(command[command.index("capacity") + 1:], [wal.BTRFS_NOCOW_TREATMENT, *arm["argv"]])
            self.assertEqual((output / "volumes-cleaned.txt").read_text().splitlines(), [token + "-data", token + "-wal"])
            flags = {"root_flags": "-------C", "child_flags": "-------C", "file_flags": "-------C"}
            mounts = {"wal_mount": wal.WAL, "backend_mount": wal.BACKEND, "wal_fs": "btrfs",
                      "backend_fs": "btrfs", "wal_bytes": 1024, "btrfs_nocow": {"wal": flags, "backend": flags}}
            scaling.write_json(output / "storage-layout.json", mounts)
            layout = {"wal_root": wal.WAL}
            membership = {"members": {f"capacity-{i}": {"data_dir": f"{wal.BACKEND}/fixture/capacity-{i}"} for i in range(3)}}
            build = {"images": {"python": wal.PYTHON}}
            verified, _ = verify.check_mounts(output, "mmo-20hz-8", layout, membership, build, btrfs_nocow=True)
            self.assertEqual(verified, mounts)
            with self.assertRaisesRegex(ValueError, "unexpected NOCOW fixture metadata"):
                verify.check_mounts(output, "mmo-20hz-8", layout, membership, build)
            del mounts["btrfs_nocow"]
            scaling.write_json(output / "storage-layout.json", mounts)
            with self.assertRaisesRegex(ValueError, "missing NOCOW volume evidence"):
                verify.check_mounts(output, "mmo-20hz-8", layout, membership, build, btrfs_nocow=True)

    def test_fixture_declaration_controls_matrix_verification(self):
        for flag in ((), ("--btrfs-nocow",)):
            with self.subTest(flag=flag), TemporaryDirectory() as scratch:
                root = Path(scratch)
                plan = self.matrix_plan("--profiles", "mmo", "--workers", "8", "--tick-hz", "20", *flag)
                scaling.write_json(root / "matrix-plan.json", plan)
                scaling.write_json(root / "build.json", {})
                with patch.object(verify, "verify_build", return_value=[]):
                    with patch.object(scaling, "verify_arm", return_value={"passed": True, "issues": []}) as trial:
                        self.assertEqual(scaling.verify_matrix(root), 0)
                self.assertEqual(trial.call_args.kwargs, {"btrfs_nocow": bool(flag)})

    def test_failed_capacity_arm_keeps_evidence_and_cleans_its_volumes(self):
        commands = []

        def check(argv, **_):
            commands.append(argv)
            if argv[:3] == ["docker", "volume", "create"]:
                return argv[-1]
            self.assertEqual(argv[:3], ["docker", "volume", "rm"])
            return "\n".join(argv[3:])

        manifest = self.plan()["mmo-20hz-2"]
        with TemporaryDirectory() as scratch:
            root = Path(scratch)
            evidence = root / "mmo"
            with patch.object(wal, "check", side_effect=check):
                with patch.object(scaling.subprocess, "run", return_value=subprocess.CompletedProcess([], 1)):
                    scaling.run_arm(wal, root / "fixture", evidence, manifest["argv"])
            recorded = json.loads((evidence / "command.json").read_text())
            self.assertEqual(recorded[recorded.index("--network") + 1], "none")
            index = recorded.index("capacity")
            self.assertEqual(recorded[index + 1:], ["disk", *manifest["argv"]])
            self.assertEqual((evidence / "capacity.exit").read_text().strip(), "1")
            volumes = (evidence / "volumes-cleaned.txt").read_text().splitlines()
            token = recorded[recorded.index("--name") + 1]
            self.assertEqual(volumes, [token + "-data", token + "-wal"])
            self.assertEqual(commands[-1][3:], volumes)


if __name__ == "__main__":
    unittest.main()
