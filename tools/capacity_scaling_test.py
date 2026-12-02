import argparse
from copy import deepcopy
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


class CapacityScalingTest(unittest.TestCase):
    def plan(self, *extra):
        parser = argparse.ArgumentParser()
        scaling.offer_arguments(parser)
        options = parser.parse_args(["--source", ".", "--tick-hz", "10", "20", "30",
                                     "--mmo-distribution", "walk", *extra])
        return scaling.make_plan(options, wal)["arms"]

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

    def test_sixteen_worker_offer_only_changes_worker_count(self):
        arms = self.plan("--profiles", "mmo", "--workers", "8", "16",
                         "--tick-hz", "20", "--mmo-entities", "1000000",
                         "--mmo-movers", "10000", "--mmo-observers", "10000")
        control = arms["mmo-20hz-8"]["argv"]
        selected = arms["mmo-20hz-16"]["argv"]
        expected = control.copy()
        expected[expected.index("--workers") + 1] = "16"
        self.assertEqual(selected, expected)

        settings = argparse.Namespace(world_size=4096, chunk_size=16, tick_hz=20)
        assignments = capacity.mesh_config(16, "mmo", settings)["assignments"]
        self.assertEqual(len({assignment["node"] for assignment in assignments}), 16)
        spans = [(a["bounds"]["Min"]["X"], a["bounds"]["Max"]["X"]) for a in assignments]
        self.assertEqual(spans, [(i * 256, (i + 1) * 256) for i in range(16)])

    def test_mmo_setup_batches_change_only_the_explicit_setup_mode(self):
        offer = ("--profiles", "mmo", "slg", "--workers", "2", "--tick-hz", "20")
        control = self.plan(*offer)
        selected = self.plan(*offer, "--mmo-setup-spawn-batch")
        flag = "--mmo-setup-spawn-batch"
        argv = selected["mmo-20hz-2"]["argv"]
        self.assertEqual(argv.count(flag), 1)
        self.assertEqual([part for part in argv if part != flag], control["mmo-20hz-2"]["argv"])
        self.assertEqual(selected["slg-20hz-2"], control["slg-20hz-2"])
        settings = argparse.Namespace(world_size=4096, chunk_size=16, tick_hz=20, mmo_setup_spawn_batch=True)
        mmo = capacity.mesh_config(2, "mmo", settings)
        self.assertTrue(mmo["durable_setup_spawn_batch"])
        self.assertNotIn(mmo["admin_token"], (mmo["secret"], mmo["client_token"], ""))
        self.assertNotIn("durable_setup_spawn_batch", capacity.mesh_config(2, "slg", settings))

    def test_tick_velocity_cohorts_only_change_the_worker_admission_policy(self):
        offer = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-wide-pages", "--mmo-large-page-guard-batch", "--mmo-guarded-stop-batch",
                 "--mmo-cold-velocity-batch", "--mmo-tick-velocity-limit", "28")
        control = self.plan(*offer)["mmo-20hz-8"]["argv"]
        treatment = self.plan(*offer, "--mmo-tick-velocity-cohorts")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-tick-velocity-cohorts"
        self.assertEqual(treatment.count(flag), 1)
        self.assertEqual([item for item in treatment if item != flag], control)
        settings = argparse.Namespace(world_size=4096, chunk_size=16, tick_hz=20, compare_motion_pages=True,
                                      sticky_motion_tick_velocity_limit=28, sticky_motion_tick_velocity_cohorts=True)
        config = capacity.mesh_config(8, "mmo", settings)
        self.assertIs(config["sticky_motion_tick_velocity_cohorts"], True)
        self.assertEqual(config["sticky_motion_tick_velocity_limit"], 28)
        self.assertIs(capacity.motion_page_report(settings, config)["sticky_motion_tick_velocity_cohorts"], True)

    def test_cold_velocity_fusion_leaves_the_formal_offer_unchanged(self):
        offer = ("--profiles", "mmo", "--workers", "16", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-wide-pages", "--mmo-large-page-guard-batch", "--mmo-guarded-stop-batch",
                 "--mmo-cold-velocity-batch", "--mmo-cold-guard-rebase", "--mmo-ack-roster-stamp",
                 "--mmo-roster-stamp", "--mmo-tick-velocity-limit", "28", "--mmo-tick-velocity-cohorts")
        control = self.plan(*offer)["mmo-20hz-16"]["argv"]
        treatment = self.plan(*offer, "--mmo-fuse-cold-velocity")["mmo-20hz-16"]["argv"]
        flag = "--sticky-motion-fuse-cold-velocity"
        self.assertEqual(treatment.count(flag), 1)
        self.assertEqual([item for item in treatment if item != flag], control)
        settings = argparse.Namespace(world_size=4096, chunk_size=16, tick_hz=20, compare_motion_pages=True,
                                      sticky_motion_fuse_cold_velocity=True)
        config = capacity.mesh_config(16, "mmo", settings)
        self.assertIs(config["sticky_motion_fuse_cold_velocity"], True)
        self.assertIs(capacity.motion_page_report(settings, config)["sticky_motion_fuse_cold_velocity"], True)

    def test_million_mmo_supplier_snapshot_changes_only_the_transport_offer(self):
        offer = ("--profiles", "mmo", "slg", "--workers", "8", "--mmo-entities", "1000000",
                 "--mmo-movers", "10000", "--mmo-observers", "10000", "--mmo-work-cache-rows", "131072")
        ordinary = self.plan(*offer)
        selected = self.plan(*offer, "--mmo-supplier-snapshot")
        flag = "--replica-supplier-snapshot"
        control = ordinary["mmo-20hz-8"]["argv"]
        args = selected["mmo-20hz-8"]["argv"]
        self.assertEqual(args.count(flag), 1)
        self.assertEqual([value for value in args if value != flag], control)
        self.assertEqual(selected["slg-20hz-8"], ordinary["slg-20hz-8"])
        values = dict(zip(args, args[1:]))
        self.assertEqual([values[key] for key in ("--entities", "--movers", "--observers", "--etcd-members",
                                                  "--round-interval", "--min-worker-tick-hz", "--max-bot-start-lag-ms",
                                                  "--work-cache-rows")],
                         ["1000000", "10000", "10000", "3", "5s", "18", "250", "131072"])
        config = argparse.Namespace(world_size=4096, chunk_size=16, tick_hz=20, replica_supplier_snapshot=True)
        self.assertTrue(capacity.mesh_config(8, "mmo", config)["replica_supplier_snapshot"])
        self.assertNotIn("replica_supplier_snapshot", capacity.mesh_config(8, "slg", config))

    def test_retained_supplier_delta_offer_and_evidence(self):
        offer = ("--profiles", "mmo", "slg", "--workers", "8", "--mmo-supplier-snapshot")
        before = self.plan(*offer)
        after = self.plan(*offer, "--mmo-supplier-snapshot-delta")
        flag = "--replica-supplier-snapshot-delta"
        self.assertEqual([arg for arg in after["mmo-20hz-8"]["argv"] if arg != flag], before["mmo-20hz-8"]["argv"])
        self.assertEqual(after["slg-20hz-8"], before["slg-20hz-8"])
        run = {"supplier_delta": {"frames": 16, "changes": 3, "resets": 8, "fallback_snapshots": 1}}
        self.assertTrue(capacity.verified_supplier_delta(run, 8, 4))
        for key, value in (("frames", 0), ("changes", 0), ("resets", 7), ("fallback_snapshots", 0)):
            self.assertFalse(capacity.verified_supplier_delta(
                {"supplier_delta": {**run["supplier_delta"], key: value}}, 8, 4))

    def test_established_aoi_is_only_a_separate_setup_capture(self):
        offer = ("--profiles", "mmo", "slg", "--workers", "8", "--mmo-supplier-snapshot",
                 "--mmo-supplier-snapshot-delta", "--mmo-setup-spawn-batch")
        control = self.plan(*offer)
        flag = "--mmo-established-aoi"
        warm = self.plan(*offer, flag)
        argv = warm["mmo-20hz-8"]["argv"]
        self.assertEqual(argv.count(flag), 1)
        self.assertEqual([arg for arg in argv if arg != flag], control["mmo-20hz-8"]["argv"])
        self.assertEqual(warm["slg-20hz-8"], control["slg-20hz-8"])
        self.assertEqual((warm["mmo-20hz-8"]["duration_seconds"], warm["mmo-20hz-8"]["round_seconds"]), (120, 5))

        delta = {"frames": 8, "changes": 120, "resets": 0, "fallback_snapshots": 0}
        warm_report = {
            "mmo_setup_projection_revision": 201, "workload_started_unix_ns": 350,
            "mmo_established_aoi": {"started_unix_ns": 200, "finished_unix_ns": 300, "elapsed_ns": 100,
                                    "projection_revision": 201, "rows": 1000,
                                    "http": {"requests": 10, "request_payload_bytes": 1800, "response_payload_bytes": 20000},
                                    "supplier": {"snapshots": 1, "delta": {**delta, "frames": 0, "changes": 0, "resets": 8}}},
            "mmo_first_frame_supplier": {"snapshots": 1, "delta": delta},
            "setup": {"elapsed_ns": 150, "operations": {"establish_aoi_frame": {"attempts": 1, "errors": 0,
                      "latency_ns": {key: 100 for key in ("p50", "p95", "p99", "p99_9", "max")}}}},
            "workload": {"operations": {"observation_frame": {"attempts": 24}}},
            "supplier_delta": {**delta, "frames": 192},
        }
        self.assertTrue(capacity.verified_established_aoi(warm_report, 8, 1000))
        self.assertTrue(capacity.verified_supplier_delta(warm_report, 8, 24, established=True))
        self.assertFalse(capacity.verified_supplier_delta(warm_report, 8, 24))
        self.assertFalse(capacity.verified_supplier_delta(warm_report, 8, 23, established=True))
        mutations = (
            ("mmo_established_aoi", "finished_unix_ns", 351),
            ("mmo_established_aoi", "rows", 999),
            ("mmo_established_aoi", "projection_revision", 202),
            ("mmo_established_aoi", "error", "upstream timeout"),
            ("mmo_established_aoi", "http", {"requests": 9}),
            ("mmo_first_frame_supplier", "delta", {**delta, "resets": 1, "frames": 7}),
            ("workload", "operations", {"establish_aoi_frame": {"attempts": 1}}),
        )
        for parent, key, value in mutations:
            with self.subTest(parent=parent, key=key):
                altered = deepcopy(warm_report)
                altered[parent][key] = value
                self.assertFalse(capacity.verified_established_aoi(altered, 8, 1000))

    def test_established_aoi_rejects_unpaced_or_unseeded_offers(self):
        base = ["capacity", "--output", "/never-created", "--scenarios", "mmo", "--batch-aoi",
                "--revisioned-work-index", "--durable-sticky-ownership", "--replica-supplier-snapshot",
                "--replica-supplier-snapshot-delta", "--mmo-established-aoi"]
        for extra in (["--round-interval", "5s"], ["--mmo-setup-spawn-batch"],
                      ["--mmo-setup-spawn-batch", "--round-interval", "5s", "--samples", "24"]):
            with self.subTest(extra=extra), patch("sys.argv", base + extra), redirect_stderr(StringIO()) as error:
                with self.assertRaises(SystemExit) as stopped:
                    capacity.main()
                self.assertEqual(stopped.exception.code, 2)
                self.assertIn("--mmo-established-aoi requires", error.getvalue())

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

    def test_compaction_batch_overlay_admits_the_staged_100k_capacity_cli(self):
        arms = self.plan("--profiles", "mmo", "--workers", "8", "--mmo-entities", "100000",
                         "--mmo-movers", "5000", "--mmo-observers", "5000", "--mmo-seconds", "600",
                         "--mmo-setup-budget-seconds", "2400", "--mmo-motion-storage", "guarded-v2",
                         "--etcd-compaction-batch-limit", "1500")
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
                              accepted.etcd_compaction_batch_limit, profile, workers),
                             (100_000, 5_000, 5_000, 3, 1500, "mmo", 8))
            with (patch("sys.argv", ["capacity.py", *argv, "--etcd-compaction-sleep-ms", "5"]),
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

    def test_sampled_guard_budget_changes_only_its_wide_arm_option(self):
        extra = ("--profiles", "mmo", "--workers", "8", "--mmo-motion-storage", "guarded-v2",
                 "--mmo-large-page-guard-batch", "--mmo-wide-pages")
        regular = self.plan(*extra)["mmo-20hz-8"]["argv"]
        candidate = self.plan(*extra, "--mmo-sampled-page-guard-budget")["mmo-20hz-8"]["argv"]
        flag = "--sticky-motion-sampled-page-guard-budget"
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

    def test_stamped_cold_reuse_reaches_only_mmo_config_and_report(self):
        key = "sticky_motion_stamped_cold_reuse"
        args = argparse.Namespace(compare_motion_pages=True, world_size=4096, chunk_size=16, tick_hz=20)
        self.assertNotIn(key, capacity.mesh_config(8, "mmo", args))
        setattr(args, key, True)
        with self.assertRaisesRegex(ValueError, "--sticky-motion-stamped-cold-reuse requires"):
            capacity.validate_motion_page_arguments(args)
        settings = capacity.mesh_config(8, "mmo", args)
        self.assertIs(settings[key], True)
        self.assertIs(capacity.motion_page_report(args, settings)[key], True)
        self.assertNotIn(key, capacity.mesh_config(8, "slg", args))

    def test_stamped_scope_reuse_is_independent_and_requires_cold_reuse(self):
        key = "sticky_motion_stamped_scope_reuse"
        args = argparse.Namespace(compare_motion_pages=True, world_size=4096, chunk_size=16, tick_hz=20)
        self.assertNotIn(key, capacity.mesh_config(8, "mmo", args))
        setattr(args, key, True)
        with self.assertRaisesRegex(ValueError, "--sticky-motion-stamped-scope-reuse requires"):
            capacity.validate_motion_page_arguments(args)
        settings = capacity.mesh_config(8, "mmo", args)
        self.assertIs(settings[key], True)
        self.assertIs(capacity.motion_page_report(args, settings)[key], True)
        self.assertNotIn(key, capacity.mesh_config(8, "slg", args))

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
