from argparse import Namespace
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from decimal import Decimal
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import capacity
import verify_wal_media as verify
import wal_media_experiment as driver
from worker_cadence import _worker_metrics


MODE = "durable-cross-10k"
FLAG = "--durable-sticky-ownership"
DELTA = "--sticky-motion-marker-delta"
PREFETCH = "--sticky-motion-marker-prefetch"


class StickyMMOCapacityTests(unittest.TestCase):
    def test_marker_prefetch_does_not_change_the_delta_control_path(self):
        args = Namespace(world_size=64, chunk_size=16, tick_hz=20, durable_sticky_ownership=True,
                         sticky_motion_marker_delta=True)
        self.assertNotIn('sticky_motion_marker_prefetch', capacity.mesh_config(2, 'mmo', args))
        args.sticky_motion_marker_prefetch = True
        self.assertIs(capacity.mesh_config(2, 'mmo', args)['sticky_motion_marker_prefetch'], True)
        self.assertNotIn('sticky_motion_marker_prefetch', capacity.mesh_config(2, 'slg', args))
        settings = {'durable_sticky_ownership': True, 'sticky_motion_marker_delta': True}
        control = driver.mmo_capacity_args(MODE, **settings)
        candidate = driver.mmo_capacity_args(MODE, sticky_motion_marker_prefetch=True, **settings)
        self.assertEqual(candidate, [*control, PREFETCH])
        verify.check_cross_10k_command(candidate, {}, {}, True, marker_delta=True, marker_prefetch=True)
        for bad in (control, [*candidate, PREFETCH]):
            with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                verify.check_cross_10k_command(bad, {}, {}, True, marker_delta=True, marker_prefetch=True)

    def test_marker_prefetch_requires_delta_before_fixture_operations(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / 'out'
            cases = (
                (capacity.main, ['capacity', '--output', str(root), '--scenarios', 'mmo', PREFETCH]),
                (driver.main, ['driver', '--source', tmp, '--etcd', str(root), '--output', str(root), '--mode', MODE, PREFETCH]),
                (verify.main, ['verify', tmp, str(root), 'A1', '--mode', MODE, PREFETCH]),
            )
            for entry, args in cases:
                with self.subTest(entry=entry.__module__):
                    with (patch('sys.argv', args), redirect_stderr(StringIO()) as stderr,
                          self.assertRaises(SystemExit) as raised):
                        entry()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn(PREFETCH + ' requires ' + DELTA, stderr.getvalue())
                    self.assertFalse(root.exists())

    def test_prefetch_counters_match_raw_worker_scrapes(self):
        tick = b'dwe_world_ticks_total 4\ndwe_world_tick_failures_total 0\n'
        before = _worker_metrics(tick)
        expected = {'attempted_reads': 2, 'requested_rows': 128, 'reused_rows': 125}
        lines = ''.join(f'dwe_world_work_tick_marker_prefetch_total{{kind="{name}"}} {n}\n'
                        for name, n in expected.items())
        after = _worker_metrics(tick + lines.encode())
        self.assertEqual(verify.motion_prefetch_samples([before, after], 'node-0'), expected)
        with self.assertRaisesRegex(ValueError, 'missing or invalid motion prefetch'):
            verify.motion_prefetch_samples([after, before], 'node-0')

    def test_marker_delta_changes_only_the_requested_policy(self):
        settings = Namespace(world_size=64, chunk_size=16, tick_hz=20, durable_sticky_ownership=True)
        self.assertNotIn('sticky_motion_marker_delta', capacity.mesh_config(2, 'mmo', settings))
        settings.sticky_motion_marker_delta = True
        self.assertIs(capacity.mesh_config(2, 'mmo', settings)['sticky_motion_marker_delta'], True)
        self.assertNotIn('sticky_motion_marker_delta', capacity.mesh_config(2, 'slg', settings))

        control = driver.mmo_capacity_args(MODE, durable_sticky_ownership=True)
        candidate = driver.mmo_capacity_args(MODE, durable_sticky_ownership=True, sticky_motion_marker_delta=True)
        self.assertEqual(candidate, [*control, DELTA])
        verify.check_cross_10k_command(candidate, {}, {}, True, marker_delta=True)
        for bad in (control, [*candidate, DELTA]):
            with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                verify.check_cross_10k_command(bad, {}, {}, True, marker_delta=True)

    def test_marker_delta_requires_sticky_modes_before_loading_evidence(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / 'out'
            cases = (
                (capacity.main, ['capacity', '--output', str(root), '--scenarios', 'slg', DELTA]),
                (driver.main, ['driver', '--source', tmp, '--etcd', str(root), '--output', str(root), '--mode', MODE, DELTA]),
                (verify.main, ['verify', tmp, str(root), 'A1', '--mode', MODE, DELTA]),
            )
            for entry, args in cases:
                with self.subTest(entry=entry.__module__):
                    with (patch('sys.argv', args), redirect_stderr(StringIO()) as stderr,
                          self.assertRaises(SystemExit) as raised):
                        entry()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn(DELTA + ' requires', stderr.getvalue())
                    self.assertFalse(root.exists())

    def test_delta_counters_are_complete_and_never_reset(self):
        samples = [
            {'work_tick_marker_delta': {'full_rows': 90, 'attempted_reads': 0, 'proved_reads': 0,
                                       'fallback_reads': 0, 'changed_rows': 0}},
            {'work_tick_marker_delta': {'full_rows': 180, 'attempted_reads': 1, 'proved_reads': 0,
                                       'fallback_reads': 1, 'changed_rows': 0}},
            {'work_tick_marker_delta': {'full_rows': 180, 'attempted_reads': 2, 'proved_reads': 1,
                                       'fallback_reads': 1, 'changed_rows': 3}},
        ]
        self.assertEqual(verify.motion_marker_samples(samples, 'node-0'), {
            'full_rows': 90, 'attempted_reads': 2, 'proved_reads': 1, 'fallback_reads': 1, 'changed_rows': 3})
        missing = deepcopy(samples)
        del missing[-1]['work_tick_marker_delta']
        with self.assertRaisesRegex(ValueError, 'missing or invalid motion marker counter'):
            verify.motion_marker_samples(missing, 'node-0')
        samples[-1]['work_tick_marker_delta']['attempted_reads'] = 0
        with self.assertRaisesRegex(ValueError, 'motion marker attempted_reads reset'):
            verify.motion_marker_samples(samples, 'node-0')

    def test_launch_changes_only_sticky_option(self):
        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            arms = []
            for sticky in (False, True):
                root = Path(tmp) / str(sticky)
                root.mkdir()

                def docker_volume(command, **_):
                    return command[-1] if command[2] == "create" else "\n".join(command[3:])

                def docker_run(command, **_):
                    trial = root / "A1"
                    self.assertEqual(command, json.loads((trial / "command.json").read_text()))
                    arms.append(command[command.index("--output"):])
                    report = trial / "capacity" / "mmo-8" / "report.json"
                    report.parent.mkdir(parents=True)
                    report.write_text("{}")
                    return driver.subprocess.CompletedProcess(command, 0)

                with (patch.object(driver, "check", side_effect=docker_volume),
                      patch.object(driver.subprocess, "run", side_effect=docker_run)):
                    driver.run_case(root / "fixture", root, "A1", MODE, retention_seconds=60,
                                    quota_backend_bytes=6 << 30, etcd_leader_read_preference=True,
                                    durable_motion_ack_velocity=True, durable_sticky_ownership=sticky)
            self.assertEqual(arms[1], arms[0] + [FLAG])
            self.assertEqual(arms[0][arms[0].index("--duration") + 1], "120s")
            self.assertEqual(arms[0][arms[0].index("--round-interval") + 1], "5s")
            self.assertEqual(arms[0][arms[0].index("--movers") + 1], "1000")
            self.assertEqual(arms[0][arms[0].index("--min-worker-tick-hz") + 1], "18")

    def test_wrong_driver_mode_rejected_before_staging(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "out"
            args = ["driver", "--source", tmp, "--etcd", str(Path(tmp) / "etcd"),
                    "--output", str(root), "--mode", "durable-cross", FLAG]
            with (patch("sys.argv", args), redirect_stderr(StringIO()) as stderr,
                  self.assertRaises(SystemExit) as raised):
                driver.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn("requires durable-slg or durable-cross-10k", stderr.getvalue())
            self.assertFalse(root.exists())

    def test_manifest_rejects_missing_duplicate_and_unexpected_authority_flag(self):
        layout = {'auto_compaction': {'retention_seconds': 60}, 'quota_backend_bytes': 6 << 30}
        report = {'etcd_leader_read_preference': True, 'durable_motion_ack_velocity': True}
        control = driver.mmo_capacity_args(MODE, retention_seconds=60, quota_backend_bytes=6 << 30, **report)
        sticky = control + [FLAG]
        verify.check_cross_10k_command(control, layout, report, False)
        verify.check_cross_10k_command(sticky, layout, report, True)
        changed = sticky[:]
        changed[changed.index('--round-interval') + 1] = '6s'
        for command, requested in ((control, True), (sticky, False), (sticky + [FLAG], True), (changed, True)):
            with self.subTest(command=command, requested=requested):
                with self.assertRaisesRegex(ValueError, "recorded process arguments"):
                    verify.check_cross_10k_command(command, layout, report, requested)

    def test_report_requires_the_selected_authority_flag(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = root / "A1" / "capacity" / "mmo-8" / "report.json"
            report.parent.mkdir(parents=True)
            build = {'commit': 'a' * 40}
            identity = {'git_commit': build['commit'], 'git_modified': False, 'os': 'linux'}
            for fields, expected in (({}, True), ({'durable_sticky_ownership': True}, False),
                                     ({'durable_sticky_ownership': 1}, True)):
                report.write_text(json.dumps({**identity, **fields}))
                with self.assertRaisesRegex(ValueError, "authority placement mode differs"):
                    verify.read_trial(root, "A1", build, False, 8, cross_10k=True, durable_sticky_ownership=expected)

    def test_fixed_offer_includes_all_observations_and_original_start_lag(self):
        duration = 120 * verify.NS
        work = dict(scenario='mmo', backend='mesh', distribution='cross-all', simulation_mode='hybrid',
                    bounds={'Min': {'X': 0, 'Y': 0}, 'Max': {'X': 4096, 'Y': 4096}}, chunk_size=16,
                    cells=8, world_nodes=8, ingress_endpoints=8, entities_requested=10_000, entities_spawned=10_000,
                    observers=1_000, movers=1_000, batch_aoi=True, aoi_limit=512, parallelism=16, seed=42,
                    tick_interval_ns=50_000_000, round_interval_ns=5 * verify.NS, rounds_requested=24,
                    rounds_completed=24, duration_requested_ns=duration, paced=True, duration_ns=duration)
        work['operations'] = {kind: {'attempts': attempts, 'errors': 0}
                              for kind, attempts in (('input', 24_000), ('observe', 24_000),
                                                     ('profile_tick', 24), ('observation_frame', 24))}
        run = {'setup': {'operations': {kind: {'attempts': attempts, 'errors': 0}
                                        for kind, attempts in (('discover', 1), ('join_player', 1_000),
                                                               ('spawn_npc', 9_000))}}}
        schedule = {'max_allowed_start_lag_ms': 250, 'max_start_lag_ns': 83_000_000}
        verify.check_cross_10k_workload(run, work, schedule)
        with self.assertRaisesRegex(ValueError, 'differs from the exact 10k'):
            verify.check_cross_10k_workload(run, {**work, 'rounds_completed': 23}, schedule)
        incomplete = deepcopy(work)
        incomplete['operations']['observe']['attempts'] -= 1
        with self.assertRaisesRegex(ValueError, 'input or observation operations'):
            verify.check_cross_10k_workload(run, incomplete, schedule)

    def test_zero_handoff_evidence_does_not_replace_motion_or_cadence(self):
        stationary = {'node-0': {'automatic_handoff_attempts': 0}}
        crossing = {'node-0': {'automatic_handoff_attempts': 26}}
        self.assertEqual(verify.check_cross_10k_movement(stationary, 100, True), 0)
        self.assertEqual(verify.check_cross_10k_movement(crossing, 100, False), 26)
        with self.assertRaisesRegex(ValueError, 'no canonical motion'):
            verify.check_cross_10k_movement(stationary, 0, True)
        with self.assertRaisesRegex(ValueError, 'coupled MMO attempted no'):
            verify.check_cross_10k_movement(stationary, 100, False)
        with self.assertRaisesRegex(ValueError, 'sticky MMO performed'):
            verify.check_cross_10k_movement(crossing, 100, True)

        stats = {'node-0': {'coverage': Decimal('0.99'), 'success_hz': Decimal('17.99')}}
        gate = {'min_success_hz': 18, 'min_coverage': Decimal('0.8'),
                'failures': ['node-0: 17.990 successful Tick Hz below 18']}
        self.assertEqual(verify.check_gate(stats, gate, 1)['below_minimum'], ['node-0'])
        with self.assertRaisesRegex(ValueError, 'process status disagrees'):
            verify.check_gate(stats, gate, 0)

    def test_handoff_sampling_requires_explicit_in_window_counter(self):
        with TemporaryDirectory() as tmp:
            capacity = Path(tmp)
            for when, total in (('before', 0), ('after', 90)):
                (capacity / f'worker-0-{when}.prom').write_text(
                    'dwe_world_worker_info{node="node-0",incarnation="stable"} 1\n'
                    f'dwe_world_handoffs_total {total}\n')
            raw = capacity / 'worker-ticks.jsonl'
            cadence = {'workers': {'node-0': {
                'status': 'measured', 'scrape_errors': 0, 'samples': 2, 'covered_ns': verify.NS,
                'attempts': 20, 'failures': 0, 'successes': 20, 'success_hz': Decimal(20),
            }}}

            def row(at, attempts, motion, handoffs):
                return {'worker': 'node-0', 'started_unix_ns': at, 'ended_unix_ns': at + 1,
                        'started_monotonic_ns': at, 'ended_monotonic_ns': at + 1,
                        'attempts': attempts, 'failures': 0, 'motion_batches': {'rows_acknowledged': motion},
                        'scalar_handoffs': {'attempts': handoffs}}

            samples = [row(1, 0, 0, 0), row(verify.NS + 1, 20, 200, 0), row(2 * verify.NS + 1, 40, 400, 90)]

            def write_samples():
                raw.write_text(''.join(json.dumps(sample) + '\n' for sample in samples))

            write_samples()
            stats = verify.worker_samples(capacity, 1, verify.NS + 2, cadence, 1, verify_handoffs=True)
            self.assertEqual(stats['node-0']['automatic_handoff_attempts_in_window'], 0)
            self.assertEqual(stats['node-0']['automatic_handoff_attempts'], 90)
            self.assertEqual(stats['node-0']['motion_rows_acknowledged'], 200)
            samples[1].pop('scalar_handoffs')
            write_samples()
            with self.assertRaisesRegex(ValueError, 'missing or invalid automatic handoff counter'):
                verify.worker_samples(capacity, 1, verify.NS + 2, cadence, 1, verify_handoffs=True)
