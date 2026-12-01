import argparse
from contextlib import redirect_stderr
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity
import capacity_scaling as scaling
import wal_media_experiment as wal
import verify_wal_media as verify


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

    def test_compaction_batch_is_the_only_change_to_the_large_fixed_offer(self):
        offer = ("--profiles", "mmo", "--workers", "8", "--mmo-entities", "100000",
                 "--mmo-movers", "5000", "--mmo-observers", "5000", "--mmo-seconds", "600",
                 "--mmo-setup-budget-seconds", "2400")
        control = self.plan(*offer)["mmo-20hz-8"]
        treatment = self.plan(*offer, "--etcd-compaction-batch-limit", "1500")["mmo-20hz-8"]
        self.assertEqual(treatment["argv"], [*control["argv"], "--etcd-compaction-batch-limit", "1500"])
        self.assertNotIn("compaction_tuning", control)
        self.assertEqual(treatment["compaction_tuning"], {"batch_limit": 1500})
        layout = {"compaction_tuning": {"batch_limit": 1500}, "quota_backend_bytes": scaling.QUOTA_BYTES,
                  "auto_compaction": {"mode": "periodic", "retention_seconds": 30}}
        scaling.check_compaction_offer(treatment, layout)
        with self.assertRaisesRegex(ValueError, "manifest differ"):
            scaling.check_compaction_offer(treatment, {**layout, "compaction_tuning": {"batch_limit": 1000}})
        with self.assertRaisesRegex(ValueError, "changed the retention"):
            scaling.check_compaction_offer(treatment, {**layout, "auto_compaction": {"retention_seconds": 15}})
        forged = {**treatment, "argv": [*treatment["argv"][:-2], "--etcd-compaction-sleep-ms", "1", *treatment["argv"][-2:]]}
        with self.assertRaisesRegex(ValueError, "differs from the declared"):
            scaling.check_compaction_offer(forged, layout)

    def test_compaction_sleep_adds_only_one_parameter_to_same_build_control(self):
        offer = ("--profiles", "mmo", "--workers", "8", "--mmo-entities", "100000", "--mmo-movers", "5000",
                 "--mmo-observers", "5000", "--mmo-seconds", "600", "--etcd-compaction-batch-limit", "1500")
        arm = "mmo-20hz-8"
        control = {"arms": {arm: self.plan(*offer)[arm]}}
        selected = {"arms": {arm: self.plan(*offer, "--etcd-compaction-sleep-ms", "15")[arm]}}
        baseline, treatment = control["arms"][arm], selected["arms"][arm]
        self.assertEqual(treatment["argv"], [*baseline["argv"], "--etcd-compaction-sleep-ms", "15"])
        self.assertEqual(treatment["compaction_tuning"], {"batch_limit": 1500, "sleep_ms": 15})
        layout = {"compaction_tuning": treatment["compaction_tuning"], "quota_backend_bytes": scaling.QUOTA_BYTES,
                  "auto_compaction": {"mode": "periodic", "retention_seconds": 30}}
        scaling.check_compaction_offer(treatment, layout)
        with self.assertRaisesRegex(ValueError, "manifest differ"):
            scaling.check_compaction_offer(treatment, {**layout, "compaction_tuning": {"batch_limit": 1500}})
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source, fixture = root / "source", root / "fixture"
            for tree in (source, fixture):
                tool = tree / scaling.CAPACITY_TOOL
                tool.parent.mkdir(parents=True)
                tool.write_text("# Original staged capacity script\n")
            build_path = root / "build.json"
            scaling.write_json(build_path, {"commit": "d2bcfd8", "sha256": {"worldd": "same"}})
            scaling.plan_capacity_overlay(control, source)
            scaling.stage_capacity_overlay(root, fixture, control)
            scaling.write_json(root / "matrix-plan.json", control)
            scaling.plan_capacity_overlay(selected, source)
            build = {**verify.read(build_path), "capacity_tool_overlay": selected["capacity_tool_overlay"]}
            with patch.object(verify, "verify_build") as check_build:
                result = scaling.check_compaction_sleep_control(selected, build, root, verify)
                self.assertEqual(result["matrix_plan_sha256"], scaling.sha256(root / "matrix-plan.json"))
                check_build.assert_called_once()
                with self.assertRaisesRegex(ValueError, "same runtime build"):
                    scaling.check_compaction_sleep_control(selected, {**build, "commit": "other"}, root, verify)
                different = treatment["argv"].index("--parallelism") + 1
                treatment["argv"][different] = "8"
                with self.assertRaisesRegex(ValueError, "settings besides the sleep interval"):
                    scaling.check_compaction_sleep_control(selected, build, root, verify)

    def test_linux_io_adds_only_the_sampling_option_to_guarded_mmo(self):
        offer = ("--profiles", "mmo", "slg", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-entities", "100000", "--mmo-movers", "5000", "--mmo-observers", "5000",
                 "--mmo-seconds", "600", "--etcd-compaction-batch-limit", "1500")
        control = self.plan(*offer)
        selected = self.plan(*offer, "--linux-io-sample-ms", "1000")
        self.assertEqual(selected["slg-20hz-8"], control["slg-20hz-8"])
        diagnostic = {**selected["mmo-20hz-8"], "argv": selected["mmo-20hz-8"]["argv"].copy()}
        self.assertEqual(scaling.check_linux_io_offer(diagnostic), 1000)
        self.assertEqual(diagnostic.pop("linux_io_sample_ms"), 1000)
        flag = diagnostic["argv"].index("--linux-io-sample-ms")
        self.assertEqual(diagnostic["argv"][flag:flag + 2], ["--linux-io-sample-ms", "1000"])
        del diagnostic["argv"][flag:flag + 2]
        self.assertEqual(diagnostic, control["mmo-20hz-8"])
        with self.assertRaisesRegex(ValueError, "linux-io-sample-ms"):
            self.plan(*offer, "--linux-io-sample-ms", "999")
        with self.assertRaisesRegex(ValueError, "requires MMO"):
            self.plan("--profiles", "slg", "--linux-io-sample-ms", "1000")
        with self.assertRaisesRegex(ValueError, "requires MMO"):
            self.plan("--profiles", "mmo", "--linux-io-sample-ms", "1000")
        with self.assertRaisesRegex(ValueError, "disagrees"):
            tampered = selected["mmo-20hz-8"]
            tampered["linux_io_sample_ms"] = 2000
            scaling.check_linux_io_offer(tampered)

    def test_linux_io_artifact_has_an_independent_diagnostic_verdict(self):
        with TemporaryDirectory() as directory:
            case = Path(directory)
            self.assertEqual(scaling.verify_linux_io(case, None, None, 1000)["status"], "workload_not_started")
            self.assertEqual(scaling.verify_linux_io(case, 100, 200, 1000)["status"], "invalid")
            observation = case / "linux-io-observation.json"
            observation.write_text("{}")
            with patch.object(scaling.linux_io, "verify_observation", return_value={"status": "partial"}) as verify:
                result = scaling.verify_linux_io(case, 100, 200, 1000)
                self.assertEqual(result, {"status": "partial", "observation_sha256": scaling.sha256(observation)})
                verify.assert_called_once_with(case, 100, 200, 1000)

    def test_mmo_worker_catchup_only_changes_the_single_lane_option(self):
        arm = ("--profiles", "mmo", "slg", "--workers", "8")
        control = self.plan(*arm)
        selected = self.plan(*arm, "--mmo-worker-tick-catchup")
        flag = "--worker-tick-catchup"
        expected = control["mmo-20hz-8"]["argv"]
        actual = selected["mmo-20hz-8"]["argv"]
        self.assertNotIn(flag, expected)
        self.assertEqual(actual.count(flag), 1)
        self.assertEqual([value for value in actual if value != flag], expected)
        self.assertEqual(selected["slg-20hz-8"], control["slg-20hz-8"])
        args = argparse.Namespace(world_size=4096, chunk_size=16, tick_hz=20, worker_tick_catchup=True)
        mmo = capacity.mesh_config(8, "mmo", args)
        self.assertTrue(mmo["worker_tick_catchup"])
        self.assertEqual((mmo["simulation_mode"], mmo["tick_interval"]), ("hybrid", 50_000_000))
        self.assertNotIn("hybrid_event_interval", mmo)
        self.assertNotIn("worker_tick_catchup", capacity.mesh_config(8, "slg", args))

    def test_compaction_batch_verifies_effective_retention_on_each_voter(self):
        members = [{"name": f"capacity-{i}"} for i in range(3)]
        startup = {"msg": "starting an etcd server", "auto-compaction-mode": "periodic",
                   "auto-compaction-retention": "30s", "auto-compaction-interval": "30s",
                   "quota-backend-bytes": scaling.QUOTA_BYTES}
        with TemporaryDirectory() as directory:
            root = Path(directory)
            for voter in members:
                log = root / f"etcd-{voter['name']}.log"
                log.write_text(json.dumps(startup) + "\n")
            scaling.check_compaction_retention(root, members)
            log.write_text(json.dumps({**startup, "auto-compaction-retention": "15s"}) + "\n")
            with self.assertRaisesRegex(ValueError, "capacity-2 effective etcd retention"):
                scaling.check_compaction_retention(root, members)

    def test_compaction_overlay_admits_the_staged_100k_capacity_cli(self):
        arms = self.plan("--profiles", "mmo", "--workers", "8", "--mmo-entities", "100000",
                         "--mmo-movers", "5000", "--mmo-observers", "5000", "--mmo-seconds", "600",
                         "--mmo-setup-budget-seconds", "2400", "--mmo-motion-storage", "guarded-v2",
                         "--etcd-compaction-batch-limit", "1500", "--etcd-compaction-sleep-ms", "15")
        plan = {"arms": {"mmo-20hz-8": arms["mmo-20hz-8"]}}
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source, fixture = root / "source", root / "fixture"
            for tree in (source, fixture):
                tool = tree / scaling.CAPACITY_TOOL
                tool.parent.mkdir(parents=True)
                tool.write_text("# Original staged capacity script\n")
            build_path = root / "build.json"
            build = {"commit": "a4e8dbf", "sha256": {"worldd": "world", "bot": "bot", "etcd": "etcd"}}
            scaling.write_json(build_path, build)
            scaling.plan_capacity_overlay(plan, source)
            scaling.stage_capacity_overlay(root, fixture, plan)
            staged_build = json.loads(build_path.read_text())
            self.assertEqual(staged_build["sha256"], build["sha256"])
            self.assertEqual(staged_build["commit"], build["commit"])
            scaling.check_capacity_overlay(root, plan, staged_build)

            spec = spec_from_file_location("staged_capacity", fixture / scaling.CAPACITY_TOOL)
            staged = module_from_spec(spec)
            spec.loader.exec_module(staged)
            wal_root = root / "wal"
            wal_root.mkdir()
            argv = plan["arms"]["mmo-20hz-8"]["argv"].copy()
            argv[argv.index("--output") + 1] = str(root / "output")
            argv[argv.index("--etcd-wal-root") + 1] = str(wal_root)
            with (patch("sys.argv", ["capacity.py", *argv]),
                  patch.object(staged.shutil, "which", return_value="/fixture/bin/etcd"),
                  patch.object(staged.subprocess, "run"), patch.object(staged, "run_case") as run):
                staged.main()
            run.assert_called_once()
            accepted, profile, workers, _ = run.call_args.args
            self.assertEqual((accepted.entities, accepted.movers, accepted.observers, accepted.etcd_members,
                              accepted.etcd_compaction_batch_limit, accepted.etcd_compaction_sleep_ms, profile, workers),
                             (100_000, 5_000, 5_000, 3, 1500, 15, "mmo", 8))
            argv[argv.index("--etcd-retention-seconds") + 1] = "15"
            with (patch("sys.argv", ["capacity.py", *argv]),
                  redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit) as rejected):
                staged.main()
            self.assertEqual(rejected.exception.code, 2)
            self.assertIn("etcd compaction tuning requires", stderr.getvalue())

            staged_tool = fixture / scaling.CAPACITY_TOOL
            staged_tool.write_text(staged_tool.read_text() + "\n# Unexpected edit\n")
            with self.assertRaisesRegex(ValueError, "digest disagrees"):
                scaling.check_capacity_overlay(root, plan, staged_build)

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

    def test_overlay_prune_only_changes_the_explicit_v2_offer(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2")
        regular = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-guarded-overlay-prune")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-guarded-overlay-prune"
        self.assertNotIn(flag, regular)
        self.assertEqual(candidate.count(flag), 1)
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
        key = "--sticky-motion-tick-velocity-limit"
        self.assertNotIn(key, ordinary)
        for limit in ("24", "28"):
            candidate = self.plan(*extra, "--mmo-tick-velocity-limit", limit)["mmo-20hz-8"]["argv"]
            i = candidate.index(key)
            self.assertEqual(candidate[i + 1], limit)
            self.assertEqual(candidate[:i] + candidate[i + 2:], ordinary)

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

    def test_compact_velocity_receipts_only_change_the_storage_offer(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages", "--mmo-roster-stamp")
        ordinary = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-compact-velocity-receipts")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-compact-velocity-receipts"
        self.assertNotIn(flag, ordinary)
        self.assertEqual(candidate.count(flag), 1)
        self.assertEqual([value for value in candidate if value != flag], ordinary)
        key = "sticky_motion_compact_velocity_receipts"
        opts = argparse.Namespace(sticky_motion_compact_velocity_receipts=True, compare_motion_pages=True,
                                  world_size=4096, chunk_size=16, tick_hz=20)
        settings = capacity.mesh_config(8, "mmo", opts)
        self.assertTrue(settings[key])
        self.assertNotIn(key, capacity.mesh_config(8, "slg", opts))
        self.assertTrue(capacity.motion_page_report(opts, settings)[key])

    def test_lossless_motion_pages_preserve_the_offer_and_reach_worker_and_report(self):
        flags = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages", "--mmo-roster-stamp",
                 "--mmo-compact-velocity-receipts")
        ordinary = self.plan(*flags)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*flags, "--mmo-lossless-motion-pages")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-lossless-pages"
        self.assertNotIn(flag, ordinary)
        self.assertEqual(candidate.count(flag), 1)
        self.assertEqual([value for value in candidate if value != flag], ordinary)
        key = "sticky_motion_lossless_pages"
        opts = argparse.Namespace(sticky_motion_lossless_pages=True, compare_motion_pages=True,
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

    def test_nocow_preserves_the_default_10ms_same_build_offer(self):
        offer = ("--profiles", "mmo", "--workers", "8", "--mmo-seconds", "600", "--mmo-entities", "100000",
                 "--mmo-movers", "5000", "--mmo-observers", "5000", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-worker-tick-catchup", "--etcd-compaction-batch-limit", "1500",
                 "--linux-io-sample-ms", "1000")
        ordinary, nocow = self.matrix_plan(*offer), self.matrix_plan(*offer, "--btrfs-nocow")
        self.assertEqual(ordinary["fixture"], scaling.ORDINARY_FIXTURE)
        self.assertEqual(nocow["fixture"], scaling.BTRFS_NOCOW_FIXTURE)
        self.assertEqual(ordinary["arms"], nocow["arms"])
        arm = nocow["arms"]["mmo-20hz-8"]
        self.assertEqual(scaling.check_linux_io_offer(arm), 1000)
        self.assertNotIn("--etcd-compaction-sleep-ms", arm["argv"])

    def test_nocow_launch_leaves_only_new_isolated_volumes(self):
        def check(argv, **_):
            if argv[:3] == ["docker", "volume", "create"]:
                self.assertIn("--label", argv)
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
            with patch.object(wal, "check", side_effect=check), patch.object(
                    scaling.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)):
                scaling.run_arm(wal, fixture, output, arm["argv"], btrfs_nocow=True)
            command = verify.read(output / "command.json")
            token = command[command.index("--name") + 1]
            self.assertRegex(token, r"^dwe-wal-[0-9a-f]{32}$")
            self.assertEqual(command[command.index("capacity") + 1:], [wal.BTRFS_NOCOW_TREATMENT, *arm["argv"]])
            self.assertIn(scaling.NOCOW_CAPTURE, command)
            self.assertNotIn("--unsafe-no-fsync", command)
            self.assertEqual((output / "volumes-cleaned.txt").read_text().splitlines(),
                             [token + "-data", token + "-wal"])

    def test_nocow_captures_and_independently_verifies_actual_etcd_files(self):
        with TemporaryDirectory() as scratch:
            case = Path(scratch)
            data, wal_path = case / "data/dwe-capacity", case / "wal/dwe-capacity-wal"
            members = {}
            for i in range(3):
                name = f"capacity-{i}"
                backend, journal = data / name, wal_path / name
                db = backend / "member/snap/db"
                db.parent.mkdir(parents=True)
                db.touch()
                journal.mkdir(parents=True)
                (journal / "0000000000000000-0000000000000000.wal").touch()
                members[name] = {"data_dir": str(backend), "wal_dir": str(journal)}

            def attributes(arguments, **kwargs):
                self.assertEqual(arguments[:2], ["lsattr", "-d"])
                self.assertEqual(kwargs["timeout"], 15)
                return "".join(f"-------C {path}\n" for path in arguments[2:])

            mounts = {"backend_mount": str(data.parent), "wal_mount": str(wal_path.parent)}
            membership = {"members": members}
            with patch.object(capacity.subprocess, "check_output", side_effect=attributes) as read:
                capacity.record_nocow_files(case, data, wal_path)
                read.assert_called_once()
            evidence = scaling.check_nocow_files(case, mounts, membership)
            self.assertEqual(set(evidence["members"]), set(members))
            found = evidence["members"]["capacity-2"]
            wal_file = next(path for path in found if path.endswith(".wal"))
            found[wal_file] = "-----"
            scaling.write_json(case / scaling.NOCOW_AFTER, evidence)
            with self.assertRaisesRegex(ValueError, "flag missing"):
                scaling.check_nocow_files(case, mounts, membership)
            del found[wal_file]
            scaling.write_json(case / scaling.NOCOW_AFTER, evidence)
            with self.assertRaisesRegex(ValueError, "lacks its backend"):
                scaling.check_nocow_files(case, mounts, membership)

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
