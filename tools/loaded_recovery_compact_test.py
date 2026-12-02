from contextlib import redirect_stderr
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import UUID

import loaded_recovery_experiment as driver
import loaded_recovery_fixture as fixture
import verify_loaded_recovery as verify


MODE = "sticky-cross-all"
FLAG = "--sticky-motion-pages"
V2_FLAG = "--guarded-motion-v2"
PREFIX = "/evidence"


class CompactLoadedFixtureTests(unittest.TestCase):
    def test_only_explicit_sticky_fixture_selects_compatible_compact_storage(self):
        positional = (8, "node-4", "standby", "cell-4", ["http://127.0.0.1:2379"])
        default = fixture.fixture_config(*positional, sticky=True)
        compact = fixture.fixture_config(*positional, sticky=True, sticky_motion_pages=True)
        enabled = ("durable_sticky_ownership", "sticky_motion_pages", "sticky_motion_marker_delta",
                   "scoped_work_index", "revisioned_work_index")
        disabled = ("fused_work_tick_read", "revision_hinted_work_tick_read", "durable_handoff_batch", "durable_target_commit")
        self.assertNotIn("sticky_motion_pages", default)
        self.assertNotIn("sticky_motion_marker_delta", default)
        self.assertTrue(all(compact[key] is True for key in enabled))
        self.assertTrue(all(key not in compact and default[key] is True for key in disabled))
        for key in ("assignments", "bounds", "standby", "member_lease_ttl", "tick_interval", "durable_motion_batch_size"):
            self.assertEqual(compact[key], default[key], key)
        self.assertEqual(compact["standby"], [{"cell": "cell-4", "node": "standby"}])
        self.assertEqual(compact["member_lease_ttl"], 3_000_000_000)
        with self.assertRaisesRegex(ValueError, "sticky standby"):
            fixture.fixture_config(*positional, sticky_motion_pages=True)

    def test_guarded_v2_config_enables_complete_capacity_policy(self):
        positional = (8, "node-4", "standby", "cell-4", ["http://127.0.0.1:2379"])
        compact = fixture.fixture_config(*positional, sticky=True, sticky_motion_pages=True)
        guarded = fixture.fixture_config(*positional, sticky=True, sticky_motion_pages=True, guarded_motion_v2=True)
        expected = {
            "durable_motion_ack_velocity", "etcd_leader_read_preference", "sticky_motion_page_guards",
            "sticky_motion_page_wire_v2", "sticky_motion_base_hints", "sticky_motion_guard_reuse",
            "sticky_motion_guard_reuse_rebase", "sticky_motion_tick_velocity", "sticky_motion_guarded_route_hint",
        }
        self.assertEqual(set(fixture.GUARDED_MOTION_V2_KEYS), expected)
        self.assertTrue(all(guarded[key] is True and key not in compact for key in expected))
        self.assertEqual({key: value for key, value in guarded.items() if key not in expected | {"world", "secret", "client_token"}},
                         {key: value for key, value in compact.items() if key not in {"world", "secret", "client_token"}})
        with self.assertRaisesRegex(ValueError, "requires --sticky-motion-pages"):
            fixture.fixture_config(*positional, sticky=True, guarded_motion_v2=True)

    def test_driver_archives_exact_inner_fixture_arguments(self):
        token = "dwe-loaded-recovery-" + "1" * 32
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            for selected, guarded in ((False, False), (True, False), (True, True)):
                evidence = root / f"{selected}-{guarded}"
                evidence.mkdir()
                with (patch.object(driver.uuid, "uuid4", return_value=UUID("1" * 32)),
                      patch.object(driver, "check", side_effect=lambda argv, **_: argv[-1] if argv[2] == "create" else token),
                      patch.object(driver, "cleanup"),
                      patch.object(driver.subprocess, "run") as opened):
                    opened.return_value.returncode = 0
                    self.assertEqual(driver.run_case(root / "fixture", evidence, MODE, sticky_motion_pages=selected,
                                                     guarded_motion_v2=guarded), 0)
                command = opened.call_args.args[0]
                self.assertEqual(command, json.loads((evidence / "command.json").read_text()))
                verify.verify_placement_command(command, MODE, selected, guarded_motion_v2=guarded)
                tail = ["--mode", MODE, "--output", PREFIX] + ([FLAG] if selected else []) + ([V2_FLAG] if guarded else [])
                self.assertEqual(command[-len(tail):], tail)
                with self.assertRaisesRegex(ValueError, "storage policy"):
                    verify.verify_placement_command(command, MODE, not selected)
                if selected:
                    with self.assertRaisesRegex(ValueError, "storage policy"):
                        verify.verify_placement_command(command, MODE, True, guarded_motion_v2=not guarded)
                for flag in (FLAG + "=true", V2_FLAG + "=true"):
                    with self.assertRaisesRegex(ValueError, "storage policy"):
                        verify.verify_placement_command([flag, *command], MODE, selected, guarded_motion_v2=guarded)

    def test_rejects_other_suites_before_io(self):
        with TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            entries = (
                (driver.main, ["driver", "--source", "/missing-source", "--etcd", "/missing-etcd", "--output", str(output),
                               "--mode", "coupled-cross-all", FLAG]),
                (fixture.main, ["fixture", "--mode", "hotspot", "--output", str(output), FLAG]),
                (verify.main, ["verify", "/missing-evidence", str(output), "cross-all", FLAG]),
                (driver.main, ["driver", "--source", "/missing-source", "--etcd", "/missing-etcd", "--output", str(output),
                               "--mode", MODE, V2_FLAG]),
                (fixture.main, ["fixture", "--mode", MODE, "--output", str(output), V2_FLAG]),
                (verify.main, ["verify", "/missing-evidence", str(output), MODE, V2_FLAG]),
            )
            for entry, argv in entries:
                with (self.subTest(entry=entry), patch("sys.argv", argv), redirect_stderr(StringIO()) as stderr,
                      self.assertRaises(SystemExit) as failed):
                    entry()
                self.assertEqual(failed.exception.code, 2)
                self.assertIn("requires", stderr.getvalue())
                self.assertFalse(output.exists())

    def test_verifier_requires_independent_marker_proof_and_exact_config(self):
        settings = fixture.fixture_config(8, "node-4", "standby", "cell-4", ["http://127.0.0.1:2379"],
                                          sticky=True, sticky_motion_pages=True)
        compact = {key: settings.get(key, False) for key in fixture.COMPACT_MOTION_POLICY_KEYS}
        operator = {"compact_motion_policy": compact}
        values = {"attempted_reads": 42, "proved_reads": 38, "fallback_reads": 3}
        metrics = [f'dwe_world_work_tick_marker_delta_total{{kind="{key}"}} {value}' for key, value in values.items()]
        self.assertEqual(verify.verify_compact_motion_policy(operator, metrics, True),
                         {"configuration": compact, "source_marker_delta_at_permit": values})
        self.assertEqual(verify.verify_compact_motion_policy({}, [], False), {})
        with self.assertRaisesRegex(ValueError, "requires --sticky-motion-pages"):
            verify.verify_compact_motion_policy(operator, metrics, False)
        for changed in ({"sticky_motion_marker_delta": 1}, {"fused_work_tick_read": True}, {"unexpected": True}):
            with self.assertRaisesRegex(ValueError, "operator compact motion policy"):
                verify.verify_compact_motion_policy({"compact_motion_policy": compact | changed}, metrics, True)
        with self.assertRaisesRegex(ValueError, "unique marker delta"):
            verify.verify_compact_motion_policy(operator, [*metrics, metrics[1]], True)
        for value in ("0", "40"):
            with self.assertRaisesRegex(ValueError, "proof|prove"):
                verify.verify_compact_motion_policy(operator, [metrics[0], metrics[1].replace("38", value), metrics[2]], True)

    def guarded_metrics(self):
        return [
            'dwe_world_motion_page_wire_version{version="2"} 1',
            'dwe_world_motion_page_guard_batches_total{outcome="applied"} 125',
            'dwe_world_work_tick_compact_guard_reuse_total{kind="full_samples"} 119',
            'dwe_world_motion_tick_velocity_total{outcome="committed"} 50',
            'dwe_world_work_tick_compact_guard_rebased_rows_total 4045',
        ]

    def test_guarded_source_requires_config_wire_and_activity(self):
        settings = fixture.fixture_config(8, "node-4", "standby", "cell-4", ["http://127.0.0.1:2379"],
                                          sticky=True, sticky_motion_pages=True, guarded_motion_v2=True)
        keys = (*fixture.COMPACT_MOTION_POLICY_KEYS, *fixture.GUARDED_MOTION_V2_KEYS)
        compact = {key: settings.get(key, False) for key in keys}
        operator = {"compact_motion_policy": compact}
        marker = {"attempted_reads": 42, "proved_reads": 38, "fallback_reads": 3}
        metrics = [f'dwe_world_work_tick_marker_delta_total{{kind="{key}"}} {value}' for key, value in marker.items()]
        metrics.extend(self.guarded_metrics())
        proof = verify.verify_compact_motion_policy(operator, metrics, True, guarded_motion_v2=True)
        self.assertEqual(proof["source_marker_delta_at_permit"], marker)
        self.assertEqual(proof["source_guarded_motion_at_permit"], {
            "wire_version": 2, "guarded_batches_applied": 125, "guard_reuse_full_samples": 119,
            "tick_velocity_committed": 50, "rebased_rows": 4045,
        })
        with self.assertRaisesRegex(ValueError, "requires --guarded-motion-v2"):
            verify.verify_compact_motion_policy(operator, metrics, True)
        for key in fixture.GUARDED_MOTION_V2_KEYS:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "operator compact motion policy"):
                bad = {"compact_motion_policy": compact | {key: 1}}
                verify.verify_compact_motion_policy(bad, metrics, True, guarded_motion_v2=True)
        with self.assertRaisesRegex(ValueError, "guarded V2 page format"):
            verify.verify_compact_motion_policy(operator, metrics[:3] + metrics[4:], True, guarded_motion_v2=True)
        with self.assertRaisesRegex(ValueError, "exercise all guarded V2 paths"):
            verify.verify_compact_motion_policy(operator, [*metrics[:-1], metrics[-1].replace("4045", "0")], True,
                                               guarded_motion_v2=True)

    def test_guarded_successor_binds_rebased_path_to_live_recovery_and_identity(self):
        recovery = {"successor": "standby", "cell": "cell-4", "world": "world", "space": "space",
                    "successor_after": {"incarnation": "promoted"}}
        operator = {"timer_observed_monotonic_ns": 90, "successor_guarded_sample": {"started_ns": 91, "ended_ns": 92}}
        timing = {"recovery_process_exited_ns": 45, "bot_exited_ns": 120}
        identity = 'dwe_world_worker_info{world="world",space="space",node="standby",cell="cell-4",incarnation="promoted"} 1'
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            evidence = directory / "successor-after-recovery.prom"
            evidence.write_text("\n".join([identity, *self.guarded_metrics()]))
            proof = verify.verify_guarded_successor(directory, operator, recovery, timing)
            self.assertEqual(proof["sample_monotonic_ns"], [91, 92])
            self.assertEqual(proof["tick_velocity_committed"], 50)
            population = "\ndwe_world_real_entities 3125\n"
            body = evidence.read_text()
            evidence.write_text(body + population)
            proof = verify.verify_guarded_successor(directory, operator, recovery, timing, expected_real_entities=3125)
            self.assertEqual(proof["real_entities"], 3125)
            with self.assertRaisesRegex(ValueError, "count differs from the source"):
                verify.verify_guarded_successor(directory, operator, recovery, timing, expected_real_entities=3126)
            evidence.write_text(body + population + population)
            with self.assertRaisesRegex(ValueError, "unique dwe_world_real_entities"):
                verify.verify_guarded_successor(directory, operator, recovery, timing, expected_real_entities=3125)
            evidence.write_text(body)
            with self.assertRaisesRegex(ValueError, "outside the recovered workload"):
                verify.verify_guarded_successor(directory, operator, recovery, timing | {"bot_exited_ns": 91})
            evidence.write_text(evidence.read_text().replace("promoted", "retired"))
            with self.assertRaisesRegex(ValueError, "Worker incarnation"):
                verify.verify_guarded_successor(directory, operator, recovery, timing)

    def test_guarded_voter_launch_requires_actual_fsync_and_storage_policy(self):
        launch = ["etcd", "--auto-compaction-mode", "periodic", "--auto-compaction-retention", "30s",
                  "--quota-backend-bytes", "6442450944"]
        start = {"auto-compaction-mode": "periodic", "auto-compaction-retention": "30s",
                 "quota-backend-bytes": 6442450944}
        verify.verify_guarded_voter_launch([{"msg": "Running: ", "args": launch}], start, "voter")
        for args in (launch[:-1], [*launch, "--unsafe-no-fsync=true"],
                     [*launch, "--auto-compaction-retention=31s"]):
            with self.subTest(args=args), self.assertRaisesRegex(ValueError, "guarded V2 (durable )?storage policy"):
                verify.verify_guarded_voter_launch([{"msg": "Running: ", "args": args}], start, "voter")

    def test_native_kv_requires_actual_exact_and_write_traffic(self):
        metrics = ['dwe_world_etcd_native_kv_enabled 1',
                   'dwe_world_etcd_native_kv_requests_total{operation="exact_read"} 140',
                   'dwe_world_etcd_native_kv_requests_total{operation="write"} 90']
        self.assertEqual(verify.verify_native_kv_metrics(metrics, "source"), {"exact_read": 140, "write": 90})
        with self.assertRaisesRegex(ValueError, "execute native"):
            verify.verify_native_kv_metrics([*metrics[:-1], metrics[-1].replace("90", "0")], "successor")
        with self.assertRaisesRegex(ValueError, "unique dwe_world_etcd_native_kv_enabled"):
            verify.verify_native_kv_metrics(metrics[1:], "source")
