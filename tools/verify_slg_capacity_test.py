from contextlib import redirect_stderr
from decimal import Decimal
from io import StringIO
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import verify_slg_capacity as verify
import wal_media_experiment as driver
from workload_schedule import summarize_bot_schedule


def workload_report(static=100000, troops=10000):
    def phase(operations, *, latency=False):
        rows = {name: {'attempts': count, 'errors': 0} for name, count in operations.items()}
        if latency:
            for row in rows.values():
                row['latency_ns'] = {'p50': 1, 'p95': 2, 'p99': 3, 'p99_9': 4, 'max': 5}
        return {'attempts': sum(operations.values()), 'errors': 0, 'operations': rows,
                'elapsed_ns': 180_000_000_000 if latency else 25}

    return {
        'scenario': 'slg', 'backend': 'mesh', 'distribution': 'zoom', 'simulation_mode': 'event',
        'os': 'linux', 'architecture': 'arm64', 'gomaxprocs': 4, 'seed': 42, 'parallelism': 1,
        'bounds': {'Min': {'X': 0, 'Y': 0}, 'Max': {'X': 4096, 'Y': 4096}}, 'chunk_size': 16,
        'world_nodes': 8, 'cells': 8, 'ingress_endpoints': 8, 'entities_requested': static + troops,
        'entities_spawned': static + troops, 'movers': troops, 'observers': 5000, 'batch_aoi': True, 'paced': True,
        'tick_interval_ns': 50_000_000, 'round_interval_ns': 60_000_000_000, 'duration_requested_ns': 180_000_000_000,
        'rounds_requested': 3, 'rounds_completed': 3, 'cadence_lag_ns': {'max': 2000000},
        'round_schedule': {'started': 3, 'missed': 0, 'interrupted': 0, 'overran_slot': 0},
        'workload_started_unix_ns': 1_800_000_000_000_000_000,
        'workload_ended_unix_ns': 1_800_000_180_000_000_000,
        'setup': phase({'discover': 1, 'spawn_city': static // 2, 'spawn_resource': static // 2, 'spawn_troop': troops}),
        'workload': phase({'camera_snapshot': 3, 'camera_lod0': 5000, 'camera_lod1': 5000, 'camera_lod2': 5000,
                           'arrival_poll': 3 * troops, 'march': troops + 1}, latency=True),
        'arrivals': 2, 'marches_pending': troops - 1,
    }


class SLGCapacityTest(unittest.TestCase):
    def test_settled_cache_requires_v3_and_report_matches_expected_arm(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for program, run, argv in (
                ('driver', driver.main, ['--source', temp, '--output', str(root / 'run'), '--etcd', '/unused',
                                         '--mode', 'durable-slg', '--slg-size', 'intermediate']),
                ('verify', verify.main, [temp, str(root / 'verification.json'), '--slg-size', 'intermediate']),
            ):
                with self.subTest(program=program):
                    stderr = StringIO()
                    with (patch('sys.argv', [program, *argv, '--event-settled-work-cache']),
                          redirect_stderr(stderr), self.assertRaises(SystemExit) as raised):
                        run()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn('--event-timer-work-cache', stderr.getvalue())

            capacity = root / 'A1' / 'capacity' / 'slg-8'
            capacity.mkdir(parents=True)
            report = capacity / 'report.json'
            issue = 'reported event settled work cache setting differs from the verified offer'
            for fields, expected, mismatch in (({}, False, False), ({}, True, True),
                                               ({'event_settled_work_cache': True}, True, False),
                                               ({'event_settled_work_cache': True}, False, True),
                                               ({'event_settled_work_cache': 1}, True, True)):
                with self.subTest(fields=fields, expected=expected):
                    report.write_text(json.dumps({'event_timer_work_cache': True, **fields}))
                    checked = verify.verify_trial(root, 'intermediate', event_timer_work_cache=True,
                                                  event_settled_work_cache=expected)
                    self.assertEqual(issue in checked['issues'], mismatch, checked['issues'])

    def test_timer_cache_driver_requires_marker_delta_and_verifier_binds_report_to_arm(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output = root / 'run'
            args = ['driver', '--source', temp, '--output', str(output), '--etcd', '/unused',
                    '--mode', 'durable-slg', '--slg-size', 'intermediate', '--event-timer-work-cache']
            stderr = StringIO()
            with patch('sys.argv', args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                driver.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn('--event-timer-work-cache requires durable-slg and --event-work-marker-delta', stderr.getvalue())
            self.assertFalse(output.exists())

            capacity = root / 'A1' / 'capacity' / 'slg-8'
            capacity.mkdir(parents=True)
            report = capacity / 'report.json'
            issue = 'reported event timer work cache setting differs from the verified offer'
            for fields, expected, mismatch in (({}, False, False), ({}, True, True),
                                               ({'event_timer_work_cache': True}, False, True),
                                               ({'event_timer_work_cache': True}, True, False),
                                               ({'event_timer_work_cache': 1}, True, True)):
                with self.subTest(fields=fields, expected=expected):
                    report.write_text(json.dumps(fields))
                    checked = verify.verify_trial(root, 'intermediate', event_timer_work_cache=expected)
                    self.assertEqual(issue in checked['issues'], mismatch, checked['issues'])

    def test_linux_presets_offer_explicit_total_and_three_round_slots(self):
        for size, static, troops in (('intermediate', 10000, 1000), ('standard', 100000, 10000)):
            with self.subTest(size=size):
                args = driver.slg_capacity_args(size)
                expected = {
                    '--scenarios': 'slg', '--slg-distribution': 'zoom', '--workers': '8', '--etcd-members': '3',
                    '--entities': str(static + troops), '--movers': str(troops), '--observers': '5000',
                    '--world-size': '4096', '--chunk-size': '16', '--duration': '180s', '--round-interval': '60s',
                    '--max-bot-start-lag-ms': '250', '--min-worker-tick-hz': '18',
                }
                for flag, value in expected.items():
                    self.assertEqual(args.count(flag), 1)
                    self.assertEqual(args[args.index(flag) + 1], value)
                self.assertIn('--batch-aoi', args)
                self.assertNotIn('--event-timer-work-cache', args)
                self.assertNotIn('--event-settled-work-cache', args)
                self.assertNotIn('--mmo-distribution', args)
                self.assertNotIn('--parallelism', args)
                self.assertEqual(driver.slg_capacity_args(size, durable_event_timer_transfer=True),
                                 [*args, '--durable-event-timer-transfer'])

    def test_read_only_timer_activation_requires_selected_offer(self):
        flag = '--durable-event-timer-activation'
        with self.assertRaisesRegex(ValueError, flag + ' requires'):
            driver.slg_capacity_args('intermediate', durable_event_timer_activation=True)
        baseline = driver.slg_capacity_args('intermediate', durable_event_timer_transfer=True)
        enabled = driver.slg_capacity_args('intermediate', durable_event_timer_transfer=True,
                                           durable_event_timer_activation=True)
        self.assertEqual(enabled, [*baseline, flag])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            report = root / 'A1' / 'capacity' / 'slg-8' / 'report.json'
            report.parent.mkdir(parents=True)
            for setting in (True, False, 1):
                report.write_text(json.dumps({'durable_event_timer_transfer': True,
                                              'durable_event_timer_activation': setting}))
                issues = verify.verify_trial(root, 'intermediate', durable_event_timer_transfer=True,
                                             durable_event_timer_activation=True)['issues']
                self.assertEqual('SLG read-only timer activation differs from the verified offer' in issues,
                                 setting is not True)

    def test_anchored_plan_driver_and_verifier_bind_the_selected_arm(self):
        flag = '--event-anchored-plans'
        baseline = driver.slg_capacity_args('intermediate')
        self.assertNotIn(flag, baseline)
        self.assertEqual(driver.slg_capacity_args('intermediate', event_anchored_plans=True), [*baseline, flag])

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output = root / 'out'
            args = ['driver', '--source', temp, '--output', str(output), '--etcd', '/unused',
                    '--mode', 'durable-cross', flag]
            stderr = StringIO()
            with patch('sys.argv', args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                driver.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn(f'{flag} requires durable-slg', stderr.getvalue())
            self.assertFalse(output.exists())

            capacity = root / 'A1' / 'capacity' / 'slg-8'
            capacity.mkdir(parents=True)
            report = capacity / 'report.json'
            issue = 'SLG anchored plans differ from the verified offer'
            for fields, expected, mismatch in (({}, False, False), ({}, True, True),
                                               ({'event_anchored_plans': True}, False, True),
                                               ({'event_anchored_plans': True}, True, False),
                                               ({'event_anchored_plans': 1}, True, True)):
                with self.subTest(fields=fields, expected=expected):
                    report.write_text(json.dumps(fields))
                    checked = verify.verify_trial(root, 'intermediate', event_anchored_plans=expected)
                    self.assertEqual(issue in checked['issues'], mismatch, checked['issues'])

    def test_deadline_driver_and_verifier_require_selecting_the_same_arm(self):
        flag = '--event-deadline-work-index'
        support = {'event_work_marker_delta': True, 'event_timer_work_cache': True,
                   'event_settled_work_cache': True}
        for watch in (False, True):
            args = driver.slg_capacity_args('intermediate', **support, event_work_marker_watch=watch)
            self.assertNotIn(flag, args)
            self.assertEqual(driver.slg_capacity_args('intermediate', **support, event_work_marker_watch=watch,
                                                       event_deadline_work_index=True), [*args, flag])
        with self.assertRaisesRegex(ValueError, f'{flag} requires'):
            driver.slg_capacity_args('intermediate', event_deadline_work_index=True)

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output = root / 'out'
            args = ['driver', '--source', temp, '--output', str(output), '--etcd', '/unused',
                    '--mode', 'durable-slg', '--slg-size', 'intermediate', '--event-work-marker-delta',
                    '--event-timer-work-cache', flag]
            stderr = StringIO()
            with patch('sys.argv', args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                driver.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn(f'{flag} requires', stderr.getvalue())
            self.assertFalse(output.exists())

            args = ['verify', str(root), str(output), '--slg-size', 'intermediate', '--event-timer-work-cache', flag]
            stderr = StringIO()
            with patch('sys.argv', args), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                verify.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn(f'{flag} requires --event-settled-work-cache', stderr.getvalue())
            self.assertFalse(output.exists())

            capacity = root / 'A1' / 'capacity' / 'slg-8'
            capacity.mkdir(parents=True)
            report = capacity / 'report.json'
            issue = 'SLG event deadline work index differs from the verified offer'
            for fields, expected, mismatch in (({}, False, False), ({}, True, True),
                                               ({'event_deadline_work_index': True}, False, True),
                                               ({'event_deadline_work_index': True}, True, False),
                                               ({'event_deadline_work_index': 1}, True, True)):
                with self.subTest(fields=fields, expected=expected):
                    report.write_text(json.dumps({**support, **fields}))
                    checked = verify.verify_trial(root, 'intermediate', event_timer_work_cache=True,
                                                  event_settled_work_cache=True, event_deadline_work_index=expected)
                    self.assertEqual(issue in checked['issues'], mismatch, checked['issues'])

    def test_exact_setup_cameras_and_march_conservation_for_both_presets(self):
        for size, static, troops in (('intermediate', 10000, 1000), ('standard', 100000, 10000)):
            with self.subTest(size=size):
                run = workload_report(static, troops)
                schedule = summarize_bot_schedule(run, None, 250)
                offer = verify.check_slg_workload(run, schedule, size)
                self.assertEqual(offer['issues'], [])
                self.assertEqual(offer['setup_operations']['discover'], (1, 0))
                self.assertEqual(offer['setup_operations']['spawn_troop'], (troops, 0))
                self.assertEqual(offer['expected_operations_for_complete_rounds']['arrival_poll'], 3 * troops)
                for lod in range(3):
                    independent = sum(1 for round_index in range(3) for camera in range(5000)
                                      if (round_index + camera) % 3 == lod)
                    self.assertEqual(offer['expected_operations_for_complete_rounds'][f'camera_lod{lod}'], independent)
                self.assertEqual(offer['arrivals_observed'] + offer['marches_pending_at_bot'],
                                 offer['operations']['march'][0])

    def test_phased_offer_and_command_require_the_selected_width_and_observed_counts(self):
        for width in (1, 8):
            with self.subTest(width=width):
                arg = '--slg-troop-parallelism'
                self.assertNotIn(arg, driver.slg_capacity_args('standard'))
                self.assertEqual(driver.slg_capacity_args('standard', troop_parallelism=width)[-2:], [arg, str(width)])

                run = workload_report()
                run['slg_troop_parallelism'] = width
                run['slg_phase_rounds'] = []
                for i, launch in enumerate((10000, 1, 0)):
                    begin = run['workload_started_unix_ns'] + i * run['round_interval_ns']
                    def phase(start, planned, arrived=0):
                        return {'started_unix_ns': begin + start, 'elapsed_ns': 20, 'planned': planned,
                                'attempts': planned, 'confirmed': planned, 'errors': 0, 'arrivals': arrived}
                    run['slg_phase_rounds'].append({
                        'round': i, 'started_unix_ns': begin, 'elapsed_ns': 100,
                        'launch': phase(1, launch), 'poll': phase(30, 10000, arrived=int(i != 1)),
                        'cameras': phase(60, 5001),
                    })
                schedule = summarize_bot_schedule(run, None, 250)
                self.assertEqual(verify.check_slg_workload(run, schedule, 'standard', width)['issues'], [])
                other_width = 8 if width == 1 else 1
                wrong = verify.check_slg_workload(run, schedule, 'standard', other_width)
                self.assertIn('SLG troop dispatch width differs from the verified offer', wrong['issues'])
                run['slg_phase_rounds'][1]['poll']['attempts'] -= 1
                forged = verify.check_slg_workload(run, schedule, 'standard', width)
                self.assertIn('phased SLG operation totals disagree with the Bot report', forged['issues'])

    def test_preserves_and_fails_under_offer_application_errors_or_bad_shape(self):
        def counts(run, name, count):
            old = run['workload']['operations'][name]['attempts']
            run['workload']['attempts'] += count - old
            run['workload']['operations'][name]['attempts'] = count

        def overload(run):
            run['rounds_completed'] = 2
            run['round_schedule'] = {'started': 3, 'missed': 0, 'interrupted': 1, 'overran_slot': 1}
            counts(run, 'camera_snapshot', 2)

        def bad_lod(run):
            counts(run, 'camera_lod0', 4999)
            counts(run, 'camera_lod1', 5001)

        def app_error(run):
            run['workload']['errors'] = 1
            run['workload']['operations']['march']['errors'] = 1
            run['marches_pending'] -= 1

        def wrong_static_mix(run):
            run['setup']['operations']['spawn_city']['attempts'] -= 1
            run['setup']['operations']['spawn_resource']['attempts'] += 1

        for change, issue in (
            (overload, 'interrupted'), (bad_lod, 'LOD'), (app_error, 'application errors'),
            (lambda run: run.update(arrivals=3), 'successful marches'),
            (lambda run: run.update(entities_spawned=109999), 'setup'), (wrong_static_mix, 'setup'),
            (lambda run: run.update(observers=4999), 'unexpected Bot observers'),
        ):
            with self.subTest(issue=issue):
                run = workload_report()
                change(run)
                result = verify.check_slg_workload(run, summarize_bot_schedule(run, None, 250), 'standard')
                self.assertTrue(any(issue in value for value in result['issues']), result['issues'])
                self.assertEqual(result['operations']['camera_snapshot'][0],
                                 run['workload']['operations']['camera_snapshot']['attempts'])

    def test_driver_keeps_partial_bot_report_and_exit_under_ordinary_wal(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            report = root / 'A1' / 'capacity' / 'slg-8' / 'report.json'
            volumes = []

            def docker_volume(args, **_):
                if args[2] == 'create':
                    volumes.append(args[-1])
                    return args[-1]
                self.assertEqual(args, ['docker', 'volume', 'rm', *volumes])
                return '\n'.join(volumes)

            def docker_run(args, **kwargs):
                self.assertEqual(args[:2], ['docker', 'run'])
                self.assertEqual(args[args.index('--network') + 1], 'none')
                self.assertTrue(all('type=tmpfs' not in arg for arg in args))
                self.assertIn('--batch-aoi', args)
                self.assertEqual(args.count('--event-timer-work-cache'), 1)
                self.assertEqual(args.count('--event-work-marker-delta'), 1)
                self.assertIn('--durable-event-timer-transfer', args)
                self.assertEqual(args[-2:], ['--etcd-leader-read-preference', '--etcd-leader-write-preference'])
                recorded = json.loads((root / 'A1' / 'command.json').read_text())
                self.assertEqual(args, recorded)
                self.assertEqual(kwargs['timeout'], 680)
                report.parent.mkdir(parents=True)
                report.write_text('{"entities_spawned":123,"durable_event_timer_transfer":true,"event_timer_work_cache":true,"event_work_marker_delta":true}\n')
                return SimpleNamespace(returncode=1)

            with (patch.object(driver, 'check', side_effect=docker_volume),
                  patch.object(driver.subprocess, 'run', side_effect=docker_run)):
                driver.run_case(root / 'fixture', root, 'A1', 'durable-slg', slg_size='intermediate',
                                event_work_marker_delta=True, event_timer_work_cache=True,
                                durable_event_timer_transfer=True, etcd_leader_read_preference=True,
                                etcd_leader_write_preference=True)
            self.assertEqual(len(volumes), 2)
            self.assertEqual(json.loads(report.read_text()), {'entities_spawned': 123, 'durable_event_timer_transfer': True,
                            'event_timer_work_cache': True, 'event_work_marker_delta': True})
            self.assertEqual((root / 'A1' / 'capacity.exit').read_text(), '1\n')
            rejected = verify.verify_trial(root, 'intermediate')
            self.assertFalse(rejected['passed'])
            self.assertEqual(rejected['bot']['entities_spawned'], 123)
            self.assertIn('capacity exited 1', rejected['issues'])
            self.assertEqual(rejected['raw_evidence'], str(root / 'A1'))
            message = 'SLG durable due timer transfer differs from the verified offer'
            self.assertIn(message, rejected['issues'])
            matched = verify.verify_trial(root, 'intermediate', event_timer_work_cache=True,
                                          durable_event_timer_transfer=True)
            self.assertNotIn(message, matched['issues'])
            for field in ({}, {'durable_event_timer_transfer': 1}):
                report.write_text(json.dumps(field))
                rejected = verify.verify_trial(root, 'intermediate', durable_event_timer_transfer=True)
                self.assertIn(message, rejected['issues'])

    def test_watch_fixture_and_report_require_explicit_setting(self):
        with self.assertRaisesRegex(ValueError, '--event-work-marker-watch requires'):
            driver.slg_capacity_args('intermediate', event_work_marker_watch=True)
        baseline = driver.slg_capacity_args('intermediate', event_work_marker_delta=True)
        enabled = driver.slg_capacity_args('intermediate', event_work_marker_delta=True, event_work_marker_watch=True)
        self.assertEqual(enabled, baseline + ['--event-work-marker-watch'])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            report = root / 'A1/capacity/slg-8/report.json'
            report.parent.mkdir(parents=True)
            message = 'SLG event work Watch differs from the verified offer'
            for value, expected, rejected in ((True, True, False), (1, True, True), (True, False, True)):
                report.write_text(json.dumps({'event_work_marker_watch': value}))
                result = verify.verify_trial(root, 'intermediate', event_work_marker_watch=expected)
                self.assertEqual(message in result['issues'], rejected)

    def test_sticky_policy_matches_fixture_and_report(self):
        baseline = driver.slg_capacity_args('intermediate')
        self.assertEqual(driver.slg_capacity_args('intermediate', durable_sticky_ownership=True),
                         baseline + ['--durable-sticky-ownership'])
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            report = root / 'A1/capacity/slg-8/report.json'
            report.parent.mkdir(parents=True)
            message = 'SLG authority placement mode differs from the verified offer'
            for recorded, expected, rejected in (({}, False, False), ({}, True, True),
                                                  ({'durable_sticky_ownership': True}, True, False),
                                                  ({'durable_sticky_ownership': True}, False, True),
                                                  ({'durable_sticky_ownership': 1}, True, True)):
                report.write_text(json.dumps(recorded))
                result = verify.verify_trial(root, 'intermediate', durable_sticky_ownership=expected)
                self.assertEqual(message in result['issues'], rejected)

    def test_driver_rejects_event_timer_transfer_for_mmo_before_staging(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / 'out'
            argv = ['experiment', '--source', temp, '--output', str(output), '--etcd', temp,
                    '--mode', 'durable-cross', '--durable-event-timer-transfer']
            stderr = StringIO()
            with patch('sys.argv', argv), redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
                driver.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn('--durable-event-timer-transfer requires durable-slg', stderr.getvalue())
            self.assertFalse(output.exists())

    def test_verify_normalized_docker_command_and_exact_offer(self):
        with tempfile.TemporaryDirectory() as temp:
            trial = Path(temp)
            capacity = trial / 'capacity'
            capacity.mkdir()
            (trial / 'storage-layout.json').write_text(json.dumps({
                'wal_bytes': 1, 'wal_fs': 'btrfs', 'backend_fs': 'btrfs',
                'wal_mount': '/bench-wal', 'backend_mount': '/bench-data',
            }))
            (capacity / 'etcd-layout.json').write_text(json.dumps({'wal_root': '/bench-wal'}))
            command = [
                'docker', 'run', '--network', 'none', '--name', 'isolated',
                '--mount', 'type=volume,src=fixture-data,dst=/bench-data',
                '--mount', 'type=volume,src=fixture-wal,dst=/bench-wal', '-e', 'TMPDIR=/bench-data',
                driver.PYTHON, 'capacity', 'disk', *driver.slg_capacity_args('standard'),
            ]
            raw = trial / 'command.json'
            raw.write_text(json.dumps(command))
            build = {'images': {'python': driver.PYTHON}}
            membership = {'members': {'capacity-0': {'data_dir': '/bench-data/fixture/capacity-0'}}}
            with (patch.object(verify.wal, 'check_cluster', return_value=membership),
                  patch.object(verify.wal, 'storage_samples', return_value={'leader': 'capacity-0'})):
                accepted = verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11)
                self.assertEqual(accepted['mounts']['wal_fs'], 'btrfs')
                command.extend(('--work-cache-rows', '16384'))
                raw.write_text(json.dumps(command))
                verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=8192)
                command.append('--event-work-marker-delta')
                raw.write_text(json.dumps(command))
                verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11,
                                         work_cache_rows=16384, event_work_marker_delta=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384)
                command.append('--event-work-marker-departures')
                raw.write_text(json.dumps(command))
                verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                         event_work_marker_delta=True, event_work_marker_departures=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                             event_work_marker_delta=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                             event_work_marker_delta=True, event_work_marker_departures=True,
                                             event_timer_work_cache=True)
                command.append('--event-timer-work-cache')
                raw.write_text(json.dumps(command))
                verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                         event_work_marker_delta=True, event_work_marker_departures=True,
                                         event_timer_work_cache=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                             event_work_marker_delta=True, event_work_marker_departures=True,
                                             event_timer_work_cache=True, event_settled_work_cache=True)
                command.append('--event-settled-work-cache')
                raw.write_text(json.dumps(command))
                verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                         event_work_marker_delta=True, event_work_marker_departures=True,
                                         event_timer_work_cache=True, event_settled_work_cache=True)
                command.pop()
                raw.write_text(json.dumps(command))
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                             event_work_marker_delta=True, event_work_marker_departures=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                             event_work_marker_delta=True, event_work_marker_departures=True,
                                             event_timer_work_cache=True, durable_event_timer_transfer=True)
                command.append('--durable-event-timer-transfer')
                raw.write_text(json.dumps(command))
                verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                         event_work_marker_delta=True, event_work_marker_departures=True,
                                         event_timer_work_cache=True, durable_event_timer_transfer=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11, work_cache_rows=16384,
                                             event_work_marker_delta=True, event_work_marker_departures=True,
                                             durable_event_timer_transfer=True)
                del command[-6:]
                command[command.index('--entities') + 1] = '109999'
                raw.write_text(json.dumps(command))
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, capacity, build, 'standard', 10, 11)

    def test_normalized_command_binds_deadline_index_alongside_watch(self):
        with tempfile.TemporaryDirectory() as temp:
            trial = Path(temp)
            layout = {'wal_root': '/bench-wal'}
            (trial / 'etcd-layout.json').write_text(json.dumps(layout))
            arm = {'event_work_marker_delta': True, 'event_timer_work_cache': True,
                   'event_settled_work_cache': True, 'event_work_marker_watch': True}
            command = driver.slg_capacity_args('intermediate', **arm, event_deadline_work_index=True)
            with (patch.object(verify.wal, 'check_cluster', return_value={}),
                  patch.object(verify.wal, 'check_mounts', return_value=({}, command)),
                  patch.object(verify.wal, 'storage_samples', return_value={})):
                verify.check_slg_storage(trial, trial, {}, 'intermediate', 10, 11,
                                         **arm, event_deadline_work_index=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, trial, {}, 'intermediate', 10, 11, **arm)
                command.pop()
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, trial, {}, 'intermediate', 10, 11,
                                             **arm, event_deadline_work_index=True)

    def test_paged_projection_binds_only_its_flag_and_in_window_metrics(self):
        enabled = {'event_work_marker_delta': True, 'event_timer_work_cache': True,
                   'event_settled_work_cache': True, 'event_deadline_work_index': True,
                   'durable_event_timer_transfer': True, 'durable_event_timer_target_finalize': True,
                   'worker_tick_catchup': True}
        flag = '--event-deadline-paged-projection'
        control = driver.slg_capacity_args('intermediate', **enabled)
        treatment = driver.slg_capacity_args('intermediate', **enabled, event_deadline_paged_projection=True)
        self.assertEqual(treatment, control + [flag])
        self.assertIn('--durable-event-timer-target-finalize', treatment)
        self.assertIn('--worker-tick-catchup', treatment)
        with self.assertRaisesRegex(ValueError, f'{flag} requires'):
            driver.slg_capacity_args('intermediate', event_deadline_paged_projection=True)
        with tempfile.TemporaryDirectory() as temp:
            capacity = Path(temp)
            (capacity / 'etcd-layout.json').write_text('{}')
            with (patch.object(verify.wal, 'check_cluster', return_value={}),
                  patch.object(verify.wal, 'check_mounts', return_value=({}, treatment)),
                  patch.object(verify.wal, 'storage_samples', return_value={})):
                verify.check_slg_storage(capacity, capacity, {}, 'intermediate', 10, 11,
                                         **enabled, event_deadline_paged_projection=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(capacity, capacity, {}, 'intermediate', 10, 11, **enabled)
            samples = capacity / 'worker-ticks.jsonl'
            counts = [
                {'publications': 3, 'changes': 9, 'rebuilt_pages': 5, 'copied_rows': 100},
                {'publications': 5, 'changes': 15, 'rebuilt_pages': 10, 'copied_rows': 213},
            ]
            rows = [{'worker': 'node-0', 'started_unix_ns': at, 'ended_unix_ns': at + 1,
                     'event_projection_patch': value}
                    for at, value in ((1, {}), (20, counts[0]), (80, counts[1]), (120, {}))]
            def publish():
                samples.write_text(''.join(json.dumps(row) + '\n' for row in rows))
            publish()
            observed = verify.check_paged_projection(capacity, 10, 110, ['node-0'], True)
            self.assertEqual(observed['workers']['node-0'],
                             {'publications': 2, 'changes': 6, 'rebuilt_pages': 5, 'copied_rows': 113})
            self.assertEqual(observed['issues'], [])
            control_stats = verify.check_paged_projection(capacity, 10, 110, ['node-0'], False)
            self.assertIn('node-0: paged projection metrics present in the control arm', control_stats['issues'])
            rows[1].pop('event_projection_patch')
            publish()
            with self.assertRaisesRegex(ValueError, 'incomplete paged projection counters'):
                verify.check_paged_projection(capacity, 10, 110, ['node-0'], True)
            rows[2].pop('event_projection_patch')
            publish()
            self.assertEqual(verify.check_paged_projection(capacity, 10, 110, ['node-0'], False)['issues'], [])

    def test_deadline_attribution_uses_only_window_and_detects_wrong_arm(self):
        base = {'attempt': 4, 'success': 3, 'deadline_rows': 5, 'recovery_rows': 2,
                'canonical_rows': 7, 'projection_attempt': 2, 'projection_success': 2}
        latest = {'attempt': 7, 'success': 6, 'deadline_rows': 8, 'recovery_rows': 2,
                  'canonical_rows': 10, 'projection_attempt': 3, 'projection_success': 2}
        def row(at, counts, age=0, timer=(0, 0)):
            result = {'worker': 'node-0', 'started_unix_ns': at, 'ended_unix_ns': at + 1}
            if counts is not None:
                result['work_tick_deadline_index'] = counts
                result['work_tick_oldest_due'] = {'seconds': age}
                result['event_timer_settlement_delay'] = {'timer': {'count': timer[0], 'sum_seconds': timer[1]}}
            return result

        with tempfile.TemporaryDirectory() as temp:
            capacity = Path(temp)
            samples = capacity / 'worker-ticks.jsonl'
            coverage = {'node-0': {'covered_ns': 60}}
            records = [row(1, {}), row(20, base, 0.5, (5, 1)), row(80, latest, 0.25, (7, 1.75)), row(120, {})]
            def write():
                samples.write_text(''.join(json.dumps(e) + '\n' for e in records))

            write()
            observed = verify.check_deadline_index(capacity, 10, 110, coverage, True)
            self.assertEqual(observed['issues'], [])
            worker = observed['workers']['node-0']
            self.assertEqual(worker['sparse'], {'attempt': 3, 'success': 3, 'deadline_rows': 3, 'recovery_rows': 0,
                                                'canonical_rows': 3})
            self.assertEqual(worker['projection'], {'attempt': 1, 'success': 0})
            self.assertEqual(worker['oldest_due_seconds'], {'max': Decimal('0.5'), 'last': Decimal('0.25')})
            self.assertEqual(worker['settlement_delay'],
                             {'count': 2, 'sum_seconds': Decimal('0.75'), 'mean_seconds': Decimal('0.375')})
            rejected = verify.check_deadline_index(capacity, 10, 110, coverage, False)
            self.assertEqual(rejected['issues'], ['node-0: deadline index activity in the control arm'])

            records[2] = row(80, {**latest, 'canonical_rows': 0})
            write()
            with self.assertRaisesRegex(ValueError, 'canonical_rows reset'):
                verify.check_deadline_index(capacity, 10, 110, coverage, True)

            records[2] = row(80, {**latest, 'projection_success': True})
            write()
            with self.assertRaisesRegex(ValueError, 'invalid deadline index counters'):
                verify.check_deadline_index(capacity, 10, 110, coverage, True)

            records[1:3] = [row(20, None), row(80, None)]
            write()
            self.assertEqual(verify.check_deadline_index(capacity, 10, 110, coverage, False)['issues'], [])
            with self.assertRaisesRegex(ValueError, 'incomplete deadline index counters'):
                verify.check_deadline_index(capacity, 10, 110, coverage, True)

    def test_target_finalize_command_records_only_the_selected_arm(self):
        flag = '--durable-event-timer-target-finalize'
        choices = {'event_work_marker_delta': True, 'event_timer_work_cache': True,
                   'event_settled_work_cache': True, 'event_deadline_work_index': True,
                   'durable_event_timer_transfer': True}
        with self.assertRaisesRegex(ValueError, flag + ' requires'):
            driver.slg_capacity_args('intermediate', durable_event_timer_target_finalize=True)
        baseline = driver.slg_capacity_args('intermediate', **choices)
        command = driver.slg_capacity_args('intermediate', **choices, durable_event_timer_target_finalize=True)
        self.assertEqual(command, [*baseline, flag])
        with tempfile.TemporaryDirectory() as tmp:
            trial = Path(tmp)
            (trial / 'etcd-layout.json').write_text(json.dumps({'wal_root': '/bench-wal'}))
            marker_delta = choices.pop('event_work_marker_delta')
            with (patch.object(verify.wal, 'check_cluster', return_value={}),
                  patch.object(verify.wal, 'check_mounts', return_value=({}, command)),
                  patch.object(verify.wal, 'storage_samples', return_value={})):
                verify.check_slg_storage(trial, trial, {}, 'intermediate', 10, 11,
                                         event_work_marker_delta=marker_delta, **choices,
                                         durable_event_timer_target_finalize=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, trial, {}, 'intermediate', 10, 11,
                                             event_work_marker_delta=marker_delta, **choices)

    def test_target_finalize_requires_actual_commits_and_rejects_unsupported_peers(self):
        def window(at, worker, **numbers):
            return {'started_unix_ns': at, 'ended_unix_ns': at + 1, 'worker': worker,
                    'timer_target_finalize': dict.fromkeys(verify.TIMER_TARGET_FINALIZE_KINDS, 0) | numbers}
        with tempfile.TemporaryDirectory() as temp:
            capacity = Path(temp)
            workers = {'node-0': {}, 'node-1': {}}
            samples = [window(0, 'node-0', target_applied=18), window(20, 'node-0'),
                       window(21, 'node-1'), window(70, 'node-0', target_applied=5),
                       window(75, 'node-1', requested=6, confirmed=5, unresolved=1)]
            def run(enabled=True):
                (capacity / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in samples))
                return verify.check_timer_target_finalize(capacity, 10, 110, workers, enabled)

            outcome = run()
            self.assertEqual(outcome['issues'], [])
            self.assertEqual(outcome['workers']['node-0']['target_applied'], 5)
            with self.assertRaisesRegex(ValueError, 'metrics present in the control arm'):
                run(False)
            del samples[2]['timer_target_finalize']
            with self.assertRaisesRegex(ValueError, 'absent or incomplete timer target finalize counters'):
                run()
            samples[2] = window(21, 'node-1')
            samples[4] = window(75, 'node-1', requested=6, confirmed=5, unsupported=1)
            self.assertEqual(run()['issues'], ['node-1: target did not support the timer finalize endpoint during the workload'])
            samples[3] = window(70, 'node-0')
            self.assertIn('no acknowledged target timer finalize writes during the workload', run()['issues'])

    def test_etcd_leader_preferences_bind_the_exact_slg_command_and_report(self):
        reads, writes = '--etcd-leader-read-preference', '--etcd-leader-write-preference'
        read_setting = {'etcd_leader_read_preference': True}
        both_settings = {**read_setting, 'etcd_leader_write_preference': True}
        control = driver.slg_capacity_args('intermediate')
        self.assertEqual(driver.slg_capacity_args('intermediate', **read_setting), [*control, reads])
        command = driver.slg_capacity_args('intermediate', **both_settings)
        self.assertEqual(command, [*control, reads, writes])
        self.assertEqual(command[command.index('--etcd-members') + 1], '3')
        with self.assertRaisesRegex(ValueError, f'{writes} requires {reads}'):
            driver.slg_capacity_args('intermediate', etcd_leader_write_preference=True)
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            capacity = root / 'A1' / 'capacity' / f'slg-{verify.SLG_WORKERS}'
            capacity.mkdir(parents=True)
            (capacity / 'etcd-layout.json').write_text('{}')
            with (patch.object(verify.wal, 'check_cluster', return_value={}),
                  patch.object(verify.wal, 'check_mounts', return_value=({}, command)),
                  patch.object(verify.wal, 'storage_samples', return_value={})):
                verify.check_slg_storage(root / 'A1', capacity, {}, 'intermediate', 10, 110, **both_settings)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(root / 'A1', capacity, {}, 'intermediate', 10, 110, **read_setting)
            for fields, expected, bad_modes in (
                    ({}, {}, []), (both_settings, both_settings, []),
                    (read_setting, both_settings, ['write']), (both_settings, {}, ['read', 'write']),
                    ({'etcd_leader_read_preference': 1}, read_setting, ['read'])):
                (capacity / 'report.json').write_text(json.dumps(fields))
                result = verify.verify_trial(root, 'intermediate', **expected)
                for mode in ('read', 'write'):
                    why = f'SLG etcd leader {mode} preference differs from the verified offer'
                    self.assertEqual(why in result['issues'], mode in bad_modes)

    def test_etcd_leader_preference_needs_windowed_hints_and_monotonic_acknowledgments(self):
        with tempfile.TemporaryDirectory() as temp:
            capacity = Path(temp)
            base = 9_007_199_254_740_993
            rows = [{'worker': 'node-0', 'started_unix_ns': at, 'ended_unix_ns': at + 1}
                    for at in (1, 20, 80, 120)]

            def check(reads=True, writes=True):
                (capacity / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in rows))
                return verify.check_etcd_leader_preference(capacity, 10, 110, ['node-0'], reads, writes)

            self.assertEqual(check(False, False)['issues'], [])
            with self.assertRaisesRegex(ValueError, 'absent or incomplete etcd leader read hint metrics'):
                check()
            for row, read, write, count in zip(rows, (1, 0, 1, 1), (1, 0, 1, 1), (0, base, base + 3, base + 6)):
                row['etcd_leader_read_hint'] = {'active': read}
                row['etcd_leader_write_hint'] = {'active': write, 'enabled': 1, 'preferred_write_acks': count}
            result = check()
            self.assertEqual(result['issues'], [])
            self.assertEqual(result['workers']['node-0'],
                             {'read_active_samples': 1, 'write_active_samples': 1, 'preferred_write_acks': 3})
            with self.assertRaisesRegex(ValueError, 'write hint metrics present in the control arm'):
                check(True, False)
            later = rows[2]['etcd_leader_write_hint']
            later['preferred_write_acks'] = base
            self.assertIn('no acknowledged etcd leader preferred writes during the workload', check()['issues'])
            later['preferred_write_acks'] = base - 1
            with self.assertRaisesRegex(ValueError, 'reset or precision loss'):
                check()
            later['preferred_write_acks'] = base + 3
            rows[2]['etcd_leader_read_hint']['active'] = 0
            self.assertIn('node-0: no active etcd leader read hint during the workload', check()['issues'])
            rows[2]['etcd_leader_read_hint']['active'] = True
            with self.assertRaisesRegex(ValueError, 'invalid etcd leader read hint gauge'):
                check()

    def test_timer_topology_hint_requires_its_own_flag_and_observed_route(self):
        common = {'event_work_marker_delta': True, 'event_timer_work_cache': True,
                  'event_settled_work_cache': True, 'event_deadline_work_index': True,
                  'event_deadline_paged_projection': True, 'worker_tick_catchup': True,
                  'durable_event_timer_transfer': True, 'durable_event_timer_target_finalize': True}
        flag = '--durable-event-timer-topology-hint'
        control = driver.slg_capacity_args('intermediate', **common)
        hint = driver.slg_capacity_args('intermediate', **common, durable_event_timer_topology_hint=True)
        self.assertEqual(hint, control + [flag])
        with self.assertRaisesRegex(ValueError, f'{flag} requires'):
            driver.slg_capacity_args('intermediate', durable_event_timer_topology_hint=True)
        with tempfile.TemporaryDirectory() as temp:
            capacity = Path(temp)
            (capacity / 'etcd-layout.json').write_text('{}')
            with (patch.object(verify.wal, 'check_cluster', return_value={}),
                  patch.object(verify.wal, 'check_mounts', return_value=({}, hint)),
                  patch.object(verify.wal, 'storage_samples', return_value={})):
                verify.check_slg_storage(capacity, capacity, {}, 'intermediate', 10, 11,
                                         **common, durable_event_timer_topology_hint=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(capacity, capacity, {}, 'intermediate', 10, 11, **common)
            base = dict.fromkeys(verify.TIMER_TOPOLOGY_HINT_KINDS, 0)
            later = {'attempted': 3, 'avoided_reads': 2, 'fallbacks': 1, 'confirmed': 1}
            samples = [{'worker': 'node-0', 'started_unix_ns': at, 'ended_unix_ns': at + 1,
                        'timer_topology_hint': counters}
                       for at, counters in ((1, {}), (20, base), (80, later), (120, {}))]
            def publish():
                (capacity / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in samples))
            publish()
            observed = verify.check_timer_topology_hint(capacity, 10, 110, ['node-0'], True)
            self.assertEqual(observed['workers']['node-0'], later)
            self.assertEqual(observed['issues'], [])
            with self.assertRaisesRegex(ValueError, 'metrics present in the control arm'):
                verify.check_timer_topology_hint(capacity, 10, 110, ['node-0'], False)
            later['confirmed'] = 0
            publish()
            self.assertIn('no acknowledged hinted timer routes avoided a topology read during the workload',
                          verify.check_timer_topology_hint(capacity, 10, 110, ['node-0'], True)['issues'])

    def test_catchup_records_each_worker_bound_and_exact_fixture(self):
        def sample(at, retained, skipped):
            return {'started_unix_ns': at, 'ended_unix_ns': at + 1, 'worker': 'node-0', 'attempts': 5,
                    'worker_tick_catchup': {'max_retained': 2, 'retained': retained, 'skipped': skipped}}

        with tempfile.TemporaryDirectory() as temp:
            trial = Path(temp)
            (trial / 'etcd-layout.json').write_text(json.dumps({'wal_root': '/bench-wal'}))
            options = {'event_work_marker_delta': True, 'event_timer_work_cache': True,
                       'event_settled_work_cache': True, 'event_deadline_work_index': True}
            with self.assertRaisesRegex(ValueError, '--worker-tick-catchup requires'):
                driver.slg_capacity_args('intermediate', worker_tick_catchup=True)
            baseline = driver.slg_capacity_args('intermediate', **options)
            command = driver.slg_capacity_args('intermediate', **options, worker_tick_catchup=True)
            self.assertEqual(command, [*baseline, '--worker-tick-catchup'])
            self.assertEqual(command[command.index('--min-worker-tick-hz') + 1], '18')
            with (patch.object(verify.wal, 'check_cluster', return_value={}),
                  patch.object(verify.wal, 'check_mounts', return_value=({}, command)),
                  patch.object(verify.wal, 'storage_samples', return_value={})):
                verify.check_slg_storage(trial, trial, {}, 'intermediate', 10, 110, **options, worker_tick_catchup=True)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_slg_storage(trial, trial, {}, 'intermediate', 10, 110, **options)

            rows = [sample(0, 0, 0), sample(20, 3, 9), sample(70, 7, 12)]
            def verify_rows(enabled=True):
                (trial / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in rows))
                return verify.check_worker_tick_catchup(trial, 10, 110, {'node-0': {}}, enabled)

            self.assertEqual(verify_rows()['workers']['node-0'], {'max_retained': 2, 'retained': 4, 'skipped': 3})
            with self.assertRaisesRegex(ValueError, 'catch-up metrics in the control arm'):
                verify_rows(False)
            rows[2]['worker_tick_catchup']['max_retained'] = 3
            with self.assertRaisesRegex(ValueError, 'catch-up bound must be two'):
                verify_rows()
            rows[2] = sample(70, 2, 12)
            with self.assertRaisesRegex(ValueError, 'retained reset'):
                verify_rows()
            del rows[1]['worker_tick_catchup'], rows[2]['worker_tick_catchup']
            self.assertEqual(verify_rows(False)['workers'], {})

    def test_replica_spatial_and_camera_options_bind_driver_command_and_report(self):
        options = {
            'replica_spatial_index': 'SLG replica spatial index differs from the verified offer',
            'slg_chunk_coverage': 'SLG chunk coverage differs from the verified offer',
            'slg_focused_cameras': 'SLG focused cameras differ from the verified offer',
        }
        flags = ['--' + option.replace('_', '-') for option in options]
        expected = dict.fromkeys(options, True)
        control = driver.slg_capacity_args('intermediate')
        treatment = driver.slg_capacity_args('intermediate', **expected)
        self.assertEqual(treatment, control + flags)
        self.assertEqual(treatment[treatment.index('--slg-distribution') + 1], 'zoom')

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            trial = root / 'A1'
            capacity = trial / 'capacity/slg-8'
            capacity.mkdir(parents=True)
            (capacity / 'etcd-layout.json').write_text('{}')
            report = capacity / 'report.json'
            with (patch.object(verify.wal, 'check_cluster', return_value={}),
                  patch.object(verify.wal, 'check_mounts', return_value=({}, treatment)),
                  patch.object(verify.wal, 'storage_samples', return_value={})):
                verify.check_slg_storage(trial, capacity, {}, 'intermediate', 10, 11, **expected)
                for name in options:
                    with self.subTest(name=name), self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                        verify.check_slg_storage(trial, capacity, {}, 'intermediate', 10, 11,
                                                 **dict(expected, **{name: False}))
            for recorded, selected, matches in (({}, {}, True), ({}, expected, False),
                                                 (expected, expected, True), (expected, {}, False),
                                                 (dict.fromkeys(options, 1), expected, False)):
                with self.subTest(recorded=recorded, selected=selected):
                    report.write_text(json.dumps(recorded))
                    issues = verify.verify_trial(root, 'intermediate', **selected)['issues']
                    self.assertTrue(all((message not in issues) is matches for message in options.values()), issues)

            for flag in flags:
                args = ['driver', '--source', temp, '--output', str(root / 'mmo'), '--etcd', '/unused',
                        '--mode', 'durable-cross-10k', flag]
                stderr = StringIO()
                with (self.subTest(flag=flag), patch('sys.argv', args), redirect_stderr(stderr),
                      self.assertRaises(SystemExit) as raised):
                    driver.main()
                self.assertEqual(raised.exception.code, 2)
                self.assertIn(f'{flag} requires durable-slg', stderr.getvalue())

    def test_replica_selection_deltas_bind_worker_coverage_without_index_hit_requirement(self):
        def sample(at, worker, *, reset_index=0, reset_scan=0, local_index=0, local_scan=0):
            return {'worker': worker, 'started_unix_ns': at, 'ended_unix_ns': at + 1,
                    'replica_selections': {'reset_index': reset_index, 'reset_scan': reset_scan,
                                           'local_index': local_index, 'local_scan': local_scan}}

        with tempfile.TemporaryDirectory() as temp:
            capacity = Path(temp)
            rows = [sample(0, 'outside', local_index=500), sample(11, 'node-0', local_scan=3),
                    sample(12, 'node-1', reset_scan=5), sample(31, 'node-0', local_scan=15),
                    sample(32, 'node-1', reset_scan=8), sample(49, 'node-1', local_index=500)]
            workers = {'node-0': {}, 'node-1': {}}

            def verify_rows(enabled):
                (capacity / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in rows))
                return verify.check_replica_selections(capacity, 10, 45, workers, enabled)

            treatment = verify_rows(True)
            self.assertEqual(treatment['status'], 'measured')
            self.assertEqual(treatment['issues'], [])
            self.assertEqual(treatment['totals'], {'reset_index': 0, 'reset_scan': 3, 'local_index': 0, 'local_scan': 12})
            node_0 = treatment['workers']['node-0']
            self.assertEqual(node_0['samples'], 2)
            self.assertEqual(node_0['window_unix_ns'], [11, 32])
            self.assertEqual((node_0['first']['local_scan'], node_0['last']['local_scan']), (3, 15))
            self.assertEqual(node_0['delta']['local_scan'], 12)
            self.assertEqual(verify_rows(False)['issues'], [])
            rows[3]['replica_selections']['local_index'] = 1
            self.assertEqual(verify_rows(True)['totals']['local_index'], 1)
            self.assertEqual(verify_rows(False)['issues'], ['node-0: indexed replica selections in the scan control arm'])

            rows[3]['replica_selections']['local_scan'] = 1
            with self.assertRaisesRegex(ValueError, 'replica selection local_scan reset'):
                verify_rows(True)
            rows[3]['replica_selections']['local_scan'] = True
            with self.assertRaisesRegex(ValueError, 'invalid replica selection counters'):
                verify_rows(True)
            rows[3].pop('replica_selections')
            for enabled in (True, False):
                with self.subTest(enabled=enabled), self.assertRaisesRegex(ValueError, 'incomplete replica selection'):
                    verify_rows(enabled)
            for row in rows:
                row.pop('replica_selections', None)
            self.assertEqual(verify_rows(False), {'enabled': False, 'status': 'unavailable', 'workers': {}, 'issues': []})
            with self.assertRaisesRegex(ValueError, 'incomplete replica selection'):
                verify_rows(True)

    def test_optional_process_loss_keeps_exact_etcd_proof(self):
        def etcd_rows(voter, index):
            return [{
                'kind': 'etcd', 'name': voter, 'started_unix_ns': when, 'ended_unix_ns': when,
                'started_monotonic_ns': when, 'ended_monotonic_ns': when,
                'series': dict(zip(verify.wal.ROLE_SERIES, (1, int(index == 0), 1, 1))),
            } for when in (101, 199)]

        voters = sorted(verify.wal.VOTERS)
        manifest = {
            'status': 'partial', 'periods_ms': {'etcd': 2000, 'process': 2000}, 'memory_budget_exhausted': False,
            'workload_started_unix_ns': 100, 'workload_ended_unix_ns': 200, 'marker_unix_ns': 100,
            'coverage': {'etcd': {voter: 2 for voter in voters}, 'process': {'bot': 0}},
            'in_window': 7, 'in_window_errors': 1, 'missing_process_observations': 0, 'process_limits': {}, 'host': {},
        }
        row = {'kind': 'process', 'started_unix_ns': 199, 'ended_unix_ns': 199, 'error': 'optional CPU probe missing'}
        samples = [item for index, voter in enumerate(voters) for item in etcd_rows(voter, index)] + [row]
        with (patch.object(verify.wal, 'read', return_value=manifest),
              patch.object(verify.wal, 'rows', return_value=samples),
              patch.object(verify.wal, 'histogram')):
            capacity = Path('/synthetic-slg')
            result = verify.wal.storage_samples(capacity, 100, 200, allow_partial_process=True)
            self.assertEqual(result['leader'], voters[0])
            self.assertEqual(result['process_capture']['errors'], {'optional CPU probe missing': 1})
            with self.assertRaisesRegex(ValueError, 'partial or inconsistent'):
                verify.wal.storage_samples(capacity, 100, 200)
            samples[0]['error'] = 'etcd scrape failure'
            with self.assertRaisesRegex(ValueError, 'etcd scrape error'):
                verify.wal.storage_samples(capacity, 100, 200, allow_partial_process=True)


if __name__ == '__main__':
    unittest.main()
