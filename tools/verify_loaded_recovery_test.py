import base64
from copy import deepcopy
import json
from pathlib import Path
import tempfile
import time
import unittest

from loaded_recovery_modes import STICKY_25K_SOAK_MODE
from verify_loaded_recovery import (
    check_scrape_clock, timer_unix_ns, verify_bot, verify_clock, verify_fence, verify_placement,
    verify_setup_wait, worker_progress,
)


SECOND = 1_000_000_000
OFFSET = 1_700_000_000 * SECOND


class LoadedRecoveryEvidenceTests(unittest.TestCase):
    def test_only_complete_unaffected_worker_scrapes_prove_outage_progress(self):
        operator = {'source': 'old', 'successor': 'spare', 'unaffected_workers': ['other']}
        timing = {'offset_samples_ns': [OFFSET], 'source_unavailable_ns': 20,
                  'recovered_ns': 40, 'fault_completed_ns': 18}

        def sample(worker, start, end, attempts, failures, motion):
            return {'worker': worker, 'started_monotonic_ns': start, 'ended_monotonic_ns': end,
                    'started_unix_ns': OFFSET + start, 'ended_unix_ns': OFFSET + end,
                    'attempts': attempts, 'failures': failures, 'motion_batches': {'rows_acknowledged': motion}}

        captures = [sample('other', 10, 11, 10, 0, 12), sample('other', 19, 21, 20, 0, 24),
                    sample('old', 22, 23, 30, 0, 30), sample('other', 24, 25, 30, 1, 50),
                    sample('old', 26, 27, 40, 0, 60), sample('other', 41, 42, 50, 2, 85)]
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)

            def verify(values):
                (directory / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in values))
                return worker_progress(directory, operator, timing)

            result = verify(captures)
            self.assertEqual(result['proof'], 'bot_overlap_only')
            self.assertEqual(result['progress_by_worker'], {})
            second = sample('other', 35, 36, 42, 2, 76)
            result = verify([*captures[:-1], second, captures[-1]])
            self.assertEqual(result['proof'], 'ticks_and_motion_during_outage')
            actual = result['progress_by_worker']['other']
            self.assertEqual((actual['successful_ticks'], actual['motion_rows_acknowledged']), (11, 26))
            no_motion_counter = {key: value for key, value in second.items() if key != 'motion_batches'}
            tick_only = verify([*captures[:-1], no_motion_counter, captures[-1]])
            self.assertEqual(tick_only['proof'], 'ticks_during_outage')
            self.assertIsNone(tick_only['progress_by_worker']['other']['motion_rows_acknowledged'])
            result = verify([*captures[:-1], sample('other', 35, 36, 35, 6, 76),
                             sample('other', 41, 42, 50, 6, 85)])
            self.assertEqual(result['proof'], 'motion_during_outage')
            self.assertEqual(result['motion_workers'], ['other'])
            self.assertEqual(result['tick_workers'], [])
            second['motion_batches']['rows_acknowledged'] = 2
            with self.assertRaisesRegex(ValueError, 'counters reset'):
                verify([*captures[:-1], second, captures[-1]])

    def test_failed_and_unoffered_operations_remain_evidence(self):
        schedule = {'started': 1, 'missed': 1, 'interrupted': 0, 'overran_slot': 1}
        settings = {'round_interval_ns': 5 * SECOND, 'duration_requested_ns': 10 * SECOND,
                    'rounds_requested': 2, 'rounds_completed': 1}
        begin = OFFSET + 5 * SECOND
        bot = {'os': 'linux', 'scenario': 'mmo', 'backend': 'mesh', 'paced': True,
               'git_commit': 'test-build', 'git_modified': False, 'workload_started_unix_ns': begin,
               'workload_ended_unix_ns': begin + 10 * SECOND, 'entities_requested': 32, 'entities_spawned': 32,
               'setup': {'errors': 0}, 'movers': 2, 'observers': 2, 'world_nodes': 4, 'seed': 42,
               'tick_interval_ns': 50_000_000, 'parallelism': 4, 'distribution': 'cross-all', 'round_schedule': schedule,
               'workload': {'elapsed_ns': 10 * SECOND, 'errors': 1, 'attempts': 2,
                            'operations': {'input': {'attempts': 2, 'errors': 1}}}, **settings}
        offered = {**schedule, **settings, 'expected_input_attempts': 4, 'input_attempts': 2, 'failures': ['missed round']}
        operator = {'bot_start_marker_unix_ns': begin, 'bot_exit_code': 1}
        result = verify_bot(bot, {'commit': 'test-build'}, operator, offered)
        self.assertEqual(result['operations']['input'], {'attempts': 2, 'errors': 1})
        self.assertEqual(result['reported_schedule_failures'], ['missed round'])
        self.assertEqual(set(result['issues']), {'missing_rounds', 'overran_slots', 'unoffered_inputs',
                                                'workload_errors', 'bot_exit_code'})
        self.assertEqual(result['aggregate_error_scope'], 'entire workload window')
        offered['input_attempts'] = 4
        with self.assertRaisesRegex(ValueError, 'summary disagrees'):
            verify_bot(bot, {'commit': 'test-build'}, operator, offered)

    def test_requires_clock_containment_and_permit_before_fault(self):
        def pair(instant):
            return {'monotonic_ns': instant * SECOND, 'unix_ns': OFFSET + instant * SECOND}

        operator = {'clock_before': pair(1), 'clock_after': pair(15), 'fault_started_monotonic_ns': 5 * SECOND,
                    'fault_completed_monotonic_ns': 6 * SECOND, 'fault_wall_unix_ns': OFFSET + 6 * SECOND,
                    'bot_exited_monotonic_ns': 14 * SECOND, 'recovery_exited_monotonic_ns': 12 * SECOND,
                    'fault_kind': 'SIGKILL', 'source_exit_code': -9, 'bot_alive_at_fault': True,
                    'bot_alive_at_recovery': True, 'bot_pid': 60, 'source_pid': 42,
                    'boot_id': '12345678-1234-1234-1234-123456789abc'}
        timeline = {'fault_permit_ns': 4 * SECOND, 'operator_applied_observed_ns': 7 * SECOND}
        probes = {'source_unavailable_ns': 8 * SECOND, 'first_recovered_input_ns': 9 * SECOND,
                  'first_recovered_view_ns': 10 * SECOND}
        load = [OFFSET + 2 * SECOND, OFFSET + 13 * SECOND]
        self.assertEqual(verify_clock(operator, timeline, probes, load)['recovered_ns'], 10 * SECOND)
        with self.assertRaisesRegex(ValueError, 'not contained'):
            verify_clock(operator, timeline, probes, [load[0], OFFSET + 9 * SECOND])
        operator['fault_started_monotonic_ns'] = 3 * SECOND
        with self.assertRaisesRegex(ValueError, 'out of kernel-clock order'):
            verify_clock(operator, timeline, probes, load)

    def test_explicit_setup_budget_accepts_pre_workload_wall_clock_step(self):
        shift = 741_477_412
        formal_offset = OFFSET + shift

        def pair(monotonic, offset):
            return {'monotonic_ns': monotonic, 'unix_ns': monotonic + offset}

        begin = 100 * SECOND
        window = [begin + formal_offset, begin + formal_offset + 600 * SECOND]
        operator = {'mode': STICKY_25K_SOAK_MODE,
                    'clock_before': pair(10 * SECOND, OFFSET), 'clock_after': pair(702 * SECOND, formal_offset),
                    'setup_wait': {'started': pair(11 * SECOND, OFFSET),
                                   'marker_observed': pair(begin + 10_000_000, formal_offset)},
                    'fault_started_monotonic_ns': 460 * SECOND, 'fault_completed_monotonic_ns': 461 * SECOND,
                    'fault_wall_unix_ns': formal_offset + 461 * SECOND,
                    'bot_exited_monotonic_ns': 701 * SECOND, 'recovery_exited_monotonic_ns': 470 * SECOND,
                    'fault_kind': 'SIGKILL', 'source_exit_code': -9, 'bot_alive_at_fault': True,
                    'bot_alive_at_recovery': True, 'bot_pid': 60, 'source_pid': 42,
                    'boot_id': '12345678-1234-1234-1234-123456789abc'}
        timeline = {'fault_permit_ns': 459 * SECOND, 'operator_applied_observed_ns': 462 * SECOND}
        probes = {'source_unavailable_ns': 463 * SECOND, 'first_recovered_input_ns': 466 * SECOND,
                  'first_recovered_view_ns': 464 * SECOND}

        verified = verify_setup_wait(operator, window, 420)
        self.assertEqual(verified['observed_wait_ns'], 89_010_000_000)
        self.assertEqual(verified['wall_offset_change_during_setup_ns'], shift)
        self.assertEqual(verified['workload_monotonic_ns'], [begin, 700 * SECOND])
        self.assertEqual(verify_clock(operator, timeline, probes, window, setup_wait=verified)['recovered_ns'],
                         466 * SECOND)
        with self.assertRaisesRegex(ValueError, 'wall/monotonic clock offset changed'):
            verify_clock(operator, timeline, probes, window)

        for malformed in (pair(begin - 1, formal_offset), pair(701 * SECOND, formal_offset),
                          {'monotonic_ns': True, 'unix_ns': window[0]}):
            with self.subTest(malformed=malformed):
                broken = deepcopy(operator)
                broken['setup_wait']['marker_observed'] = malformed
                with self.assertRaisesRegex(ValueError, 'Bot workload marker|paired kernel clock|within its setup budget'):
                    verify_setup_wait(broken, window, 420)
        early_exit = {**operator, 'bot_exited_monotonic_ns': 699 * SECOND}
        with self.assertRaisesRegex(ValueError, 'kernel clock'):
            verify_setup_wait(early_exit, window, 420)
        drift = 26_000_000
        late_clock_step = {**operator, 'clock_after': pair(702 * SECOND, formal_offset + drift)}
        with self.assertRaisesRegex(ValueError, 'offset changed during the formal workload'):
            verify_setup_wait(late_clock_step, window, 420)
        fault_clock_step = {**operator, 'fault_wall_unix_ns': operator['fault_wall_unix_ns'] + drift}
        with self.assertRaisesRegex(ValueError, 'wall/monotonic clock offset changed'):
            verify_clock(fault_clock_step, timeline, probes, window, setup_wait=verified)

    def test_only_dual_clock_outside_scrapes_can_use_the_setup_clock(self):
        shift = 741_477_412
        formal_offset = OFFSET + shift
        begin, end = 100 * SECOND, 700 * SECOND
        timing = {'offset_samples_ns': [formal_offset], 'workload_monotonic_ns': [begin, end],
                  'workload_unix_ns': [begin + formal_offset, end + formal_offset]}

        def scrape(left, right, offset):
            return {'started_monotonic_ns': left, 'ended_monotonic_ns': right,
                    'started_unix_ns': left + offset, 'ended_unix_ns': right + offset}

        def verify(row):
            return check_scrape_clock(row, timing, allow_outside_workload=True)

        self.assertFalse(verify(scrape(begin - SECOND, begin - SECOND // 2, OFFSET)))
        self.assertFalse(verify(scrape(end + 2 * SECOND, end + 3 * SECOND, OFFSET)))
        self.assertTrue(verify(scrape(begin - 1, begin + 1, formal_offset)))
        self.assertTrue(verify(scrape(begin, begin + 1, formal_offset)))
        with self.assertRaisesRegex(ValueError, 'formal workload'):
            # Wall time falls before the window but the kernel clock overlaps it.
            verify(scrape(begin, begin + 1, OFFSET))
        with self.assertRaisesRegex(ValueError, 'formal workload'):
            # Kernel time falls before the window but wall time overlaps it.
            verify(scrape(begin - SECOND, begin - SECOND // 2, formal_offset + SECOND))
        with self.assertRaisesRegex(ValueError, 'formal workload'):
            verify(scrape(begin + SECOND, begin + SECOND + 1, formal_offset + 26_000_000))
        with self.assertRaisesRegex(ValueError, 'timestamps are reversed'):
            verify(scrape(begin - 1, begin - 2, OFFSET))
        with self.assertRaisesRegex(ValueError, 'paired kernel clock'):
            verify({**scrape(begin - SECOND, begin - 2, OFFSET), 'ended_unix_ns': False})

    def test_fence_requires_real_peer_rejection_on_the_same_record(self):
        snapshots = {'before': {'node': 'old', 'cell': 'west', 'epoch': 1, 'record_revision': 20},
                     'after': {'node': 'new', 'cell': 'west', 'epoch': 2, 'record_revision': 39}}
        witness = {'status': 'passed', 'source': 'old', 'successor': 'new', 'cell': 'west',
                   'source_epoch': 1, 'successor_epoch': 2, 'source_record_revision': 20,
                   'successor_record_revision': 39, 'stale_peer_http_status': 409, 'stale_peer_error_code': 'stale_authority',
                   **dict.fromkeys(('incarnation_changed', 'fence_changed', 'successor_bound_to_prearmed_member',
                                    'held_state_preserved', 'stale_store_write_fenced',
                                    'stale_receipt_absent', 'record_unchanged'), True)}
        operator = {'fence_before': {'status': 'armed', 'node': 'old', 'epoch': 1, 'record_revision': 20},
                    'fence_evidence': witness}
        self.assertEqual(verify_fence(operator, snapshots)['verified']['stale_peer_http_status'], 409)
        witness['stale_peer_http_status'] = 503
        with self.assertRaisesRegex(ValueError, 'did not fence'):
            verify_fence(operator, snapshots)
        witness['stale_peer_http_status'] = 409
        witness['successor_record_revision'] = 44
        with self.assertRaisesRegex(ValueError, 'does not match'):
            verify_fence(operator, snapshots)


if __name__ == '__main__':
    unittest.main()


class PlacementRecoveryEvidenceTests(unittest.TestCase):
    def placement(self, mode, *, workload_mode=None, timer_seconds=90):
        sticky = mode == 'sticky'
        soak = workload_mode == STICKY_25K_SOAK_MODE
        duration, recovered = (600, 365) if soak else (120, 45)
        nonce = 'a' * 32
        timer_id = nonce + '-placement-timer'
        due = OFFSET + timer_seconds * SECOND + 123
        timer_timestamp = time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(due // SECOND)) + '.000000123Z'
        layout = [{'cell': str(i), 'node': f'node-{i}',
                   'bounds': {'Min': {'X': 10 * i, 'Y': 0}, 'Max': {'X': 10 * (i + 1), 'Y': 10}}} for i in range(8)]
        bounds = {'Min': {'X': 0, 'Y': 0}, 'Max': {'X': 80, 'Y': 10}}
        updated = [row | {'node': 'standby'} if row['cell'] == '4' else row for row in layout]
        spatial, position = ('5', {'X': 55, 'Y': 5}) if sticky else ('4', {'X': 45, 'Y': 5})
        zero = {'X': 0, 'Y': 0}
        request = {'mode': mode, 'timer_id': timer_id, 'timer_at_unix_ns': due,
                   'spatial_cell': spatial, 'position': position}
        component = {'Public': True, 'Data': base64.b64encode(timer_id.encode()).decode()}
        timer = {'id': timer_id, 'at': timer_timestamp,
                 'command': {'Target': 42, 'Kind': 3, 'Vector': zero,
                             'Key': 'fixture-recovered-timer', 'Component': component}}
        schedule = {'id': 'schedule:' + timer_id, 'found': True, 'owner': 'node-4',
                    'epoch': 1, 'outcome': 'applied', 'revision': 5, 'version': 3, 'view_version': 2}
        pending_fire = {'id': 'fire:' + timer_id, 'found': False}
        settled_fire = {'id': pending_fire['id'], 'found': True, 'owner': 'standby', 'epoch': 2,
                        'outcome': 'applied', 'revision': 13, 'version': 4, 'view_version': 3}

        def snapshot(owner, epoch, revision, assignments, topology, route, fired):
            operations = {'entity': 42, 'node': owner, 'cell': '4', 'epoch': epoch, 'record_revision': revision,
                          'version': 4 if fired else 3, 'view_version': 3 if fired else 2,
                          'deleted': False, 'position': position, 'velocity': zero,
                          'receipts': [schedule, settled_fire if fired else pending_fire]}
            return {'owner_node': owner, 'owner_cell': '4', 'spatial_cell': spatial, 'epoch': epoch,
                    'record_revision': revision, 'topology_revision': topology, 'route_version': route,
                    'geometry_version': 1, 'sticky_ownership': sticky, 'bounds': bounds, 'assignments': assignments,
                    'motion_barriers': [], 'pending_timers': [] if fired else [timer], 'operations': operations}

        before = snapshot('node-4', 1, 5, layout, 2, 1, False)
        after = snapshot('standby', 2, 12, updated, 10, 2, False)
        settled = snapshot('standby', 2, 13, updated, 10, 2, True)
        operator = {'mode': workload_mode or mode + '-cross-all', 'source': 'node-4', 'successor': 'standby', 'cell': '4',
                    'placement_fixture': {'mode': mode, 'lease_seconds': 3, 'bounds': bounds, 'assignments': layout,
                                          'sticky_geometry': False},
                    'fence_before': {'placement': before}, 'fence_evidence': {'placement': after,
                                                                              'source_member_expired': True},
                    'bot_alive_at_timer': True, 'timer_observed_monotonic_ns': (timer_seconds + 2) * SECOND}
        recovery = {'fixture_placement': request, 'player': 42, 'before': before['operations'],
                    'after': after['operations'], 'source_before': {'topology_version': 1},
                    'successor_after': {'topology_version': 2}}
        armed = {'fixture_placement': request, 'nonce': nonce}
        evidence = {'status': 'settled', 'settled': settled, 'observed_unix_ns': due + SECOND,
                    'component': component, 'schedule_replay': settled['operations'], 'replay_unchanged': True}
        timing = {'offset_samples_ns': [OFFSET],
                  'recovery_wall_bounds_unix_ns': [OFFSET + (recovered - 5) * SECOND, OFFSET + recovered * SECOND],
                  'recovery_process_exited_ns': recovered * SECOND, 'bot_exited_ns': (duration + 1) * SECOND}
        return deepcopy((operator, recovery, armed, evidence, timing, [OFFSET + 123, OFFSET + duration * SECOND + 123]))

    def test_both_modes_bind_placement_timing_and_durable_timer_receipts(self):
        for mode in ('coupled', 'sticky'):
            with self.subTest(mode=mode):
                result = verify_placement(*self.placement(mode))
                self.assertEqual(result['mode'], mode)
                self.assertEqual(result['timer_observation_lateness_ns'], SECOND)
        self.assertEqual(timer_unix_ns('2023-11-14T22:14:50.000000123Z'), OFFSET + 90 * SECOND + 123)
        self.assertEqual(timer_unix_ns('2023-11-14T22:14:50Z'), OFFSET + 90 * SECOND)

    def test_soak_timer_deadline_cannot_use_the_short_window_offset(self):
        result = verify_placement(*self.placement('sticky', workload_mode=STICKY_25K_SOAK_MODE, timer_seconds=480))
        self.assertEqual(result['timer_deadline_unix_ns'], OFFSET + 480 * SECOND + 123)
        self.assertEqual(result['timer_observation_lateness_ns'], SECOND)
        with self.assertRaisesRegex(ValueError, 'armed account'):
            verify_placement(*self.placement('sticky', workload_mode=STICKY_25K_SOAK_MODE))

    def test_rejects_wrong_spatial_cell_geometry_owner_or_timer_epoch(self):
        operator, recovery, armed, settled, timing, window = self.placement('sticky')
        after = operator['fence_evidence']['placement']
        for target, field, forged, issue in (
            (after, 'spatial_cell', '4', 'expected placement'),
            (after, 'geometry_version', 2, 'changed geometry'),
            (after, 'owner_node', 'node-4', 'operations do not match'),
            (settled['settled']['operations']['receipts'][1], 'epoch', 1, 'standby did not apply'),
            (settled, 'observed_unix_ns', window[0] + 80 * SECOND, 'inside the original Bot window'),
            (operator['fence_evidence'], 'source_member_expired', False, 'canonical membership'),
        ):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, issue):
                previous = target[field]
                try:
                    target[field] = forged
                    verify_placement(operator, recovery, armed, settled, timing, window)
                finally:
                    target[field] = previous
