import json
from pathlib import Path
import tempfile
import unittest

from verify_loaded_recovery import verify_bot, verify_clock, verify_fence, worker_progress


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
