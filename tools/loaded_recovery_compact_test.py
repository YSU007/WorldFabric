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

    def test_driver_archives_exact_inner_fixture_arguments(self):
        token = "dwe-loaded-recovery-" + "1" * 32
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            for selected in (False, True):
                evidence = root / str(selected)
                evidence.mkdir()
                with (patch.object(driver.uuid, "uuid4", return_value=UUID("1" * 32)),
                      patch.object(driver, "check", side_effect=lambda argv, **_: argv[-1] if argv[2] == "create" else token),
                      patch.object(driver, "cleanup"),
                      patch.object(driver.subprocess, "run") as opened):
                    opened.return_value.returncode = 0
                    self.assertEqual(driver.run_case(root / "fixture", evidence, MODE, sticky_motion_pages=selected), 0)
                command = opened.call_args.args[0]
                self.assertEqual(command, json.loads((evidence / "command.json").read_text()))
                verify.verify_placement_command(command, MODE, selected)
                with self.assertRaisesRegex(ValueError, "storage policy"):
                    verify.verify_placement_command(command, MODE, not selected)
                if selected:
                    self.assertEqual(command[-5:], ["--mode", MODE, "--output", PREFIX, FLAG])
                    with self.assertRaisesRegex(ValueError, "storage policy"):
                        verify.verify_placement_command([*command, FLAG], MODE, True)
                else:
                    self.assertEqual(command[-4:], ["--mode", MODE, "--output", PREFIX])

    def test_rejects_other_suites_before_io(self):
        with TemporaryDirectory() as temporary:
            output = Path(temporary) / "output"
            entries = (
                (driver.main, ["driver", "--source", "/missing-source", "--etcd", "/missing-etcd", "--output", str(output),
                               "--mode", "coupled-cross-all", FLAG]),
                (fixture.main, ["fixture", "--mode", "hotspot", "--output", str(output), FLAG]),
                (verify.main, ["verify", "/missing-evidence", str(output), "cross-all", FLAG]),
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
