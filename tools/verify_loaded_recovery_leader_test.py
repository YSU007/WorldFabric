import base64
from copy import deepcopy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from loaded_recovery_modes import STICKY_10K_MODE, STICKY_25K_SOAK_MODE
from verify_loaded_recovery import verify_leader_fault, verify_placement_command


SECOND = 1_000_000_000
OFFSET = 1_700_000_000 * SECOND
CLUSTER = 18446744073709551594
VOTERS = (18446744073709551595, 18446744073709551596, 18446744073709551597)
NAMES = tuple(f'capacity-{i}' for i in range(3))
URLS = tuple(f'http://127.0.0.1:{8000 + i}' for i in range(3))
PREFIX = '/dwe-loaded-quorum/' + 'f' * 32


def header(member, revision):
    return {'cluster_id': CLUSTER, 'member_id': member, 'revision': revision}


def status(indices, leader, revision=120):
    return {
        'statuses': [{'Endpoint': URLS[i], 'Status': {
            'header': header(VOTERS[i], revision), 'leader': VOTERS[leader], 'isLearner': False}} for i in indices],
        'health': [{'endpoint': URLS[i], 'health': True} for i in indices],
    }


def receipt(member, key, value, revision, snapshot):
    return {'header': header(member, snapshot), 'count': 1, 'kvs': [{
        'key': base64.b64encode(key.encode()).decode(), 'value': base64.b64encode(value.encode()).decode(),
        'create_revision': revision, 'mod_revision': revision, 'version': 1,
    }]}


def write_result(label, value, revision, writer, readers):
    key = f'{PREFIX}/{label}'
    return {'key': key, 'value': value, 'put': {'header': header(writer, revision)}, 'reads': {
        URLS[i]: receipt(VOTERS[i], key, value, revision, revision + 1) for i in readers}}


def tick(worker, started, ended, attempts, failures, motion):
    return {'worker': worker, 'started_monotonic_ns': started, 'ended_monotonic_ns': ended,
            'started_unix_ns': OFFSET + started, 'ended_unix_ns': OFFSET + ended, 'attempts': attempts,
            'failures': failures, 'motion_batches': {'rows_acknowledged': motion}}


class LeaderFirstRecoveryEvidenceTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        layout = {'configured_members': [{'name': name, 'client': url} for name, url in zip(NAMES, URLS)]}
        (self.directory / 'etcd-layout.json').write_text(json.dumps(layout))
        self.membership = {'cluster_id': format(CLUSTER, 'x'),
                           'voters': {name: {'id': format(member, 'x')} for name, member in zip(NAMES, VOTERS)}}
        self.operator = {'mode': STICKY_10K_MODE, 'source': 'source', 'successor': 'standby', 'unaffected_workers': ['other'],
                         'bot_pid': 123, 'source_pid': 456, 'clock_before': {'monotonic_ns': SECOND}}
        self.timing = {'fault_started_ns': 50 * SECOND, 'offset_samples_ns': [OFFSET, OFFSET + 25_000]}
        self.bot = [OFFSET + 10 * SECOND, OFFSET + 130 * SECOND]
        self.targets = {'targets': [{'name': name, 'endpoint': url, 'role': 'etcd', 'pid': 987 + i}
                                    for i, (name, url) in enumerate(zip(NAMES, URLS))]}
        self.scrapes = [tick('other', 29 * SECOND, 30 * SECOND, 80, 1, 120),
                        tick('other', 33 * SECOND, 34 * SECOND, 100, 1, 130),
                        tick('other', 47 * SECOND, 48 * SECOND, 120, 4, 160),
                        tick('other', 51 * SECOND, 52 * SECOND, 150, 6, 185)]
        self.fault = {'member': NAMES[0], 'endpoint': URLS[0], 'pid': 987, 'exit_code': -9,
                      'fault_started_monotonic_ns': 30 * SECOND, 'fault_completed_monotonic_ns': 31 * SECOND,
                      'fault_wall_unix_ns': OFFSET + 31 * SECOND, 'recovered_monotonic_ns': 32 * SECOND,
                      'before': status((0, 1, 2), 0), 'after': status((1, 2), 2),
                      'before_write': write_result('before', 'a' * 32, 100, VOTERS[0], (0, 1, 2)),
                      'after_write': write_result('after', 'b' * 32, 140, VOTERS[2], (1, 2)),
                      'retained_reads': {URLS[i]: receipt(VOTERS[i], f'{PREFIX}/before', 'a' * 32, 100, 150)
                                         for i in (1, 2)}}

    def verify(self):
        (self.directory / 'leader-fault.json').write_text(json.dumps(self.fault))
        (self.directory / 'resource-observation.json').write_text(json.dumps(self.targets))
        (self.directory / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in self.scrapes))
        return verify_leader_fault(self.directory, self.membership, self.operator, self.timing, self.bot)

    def test_binds_both_faults_and_durable_progress_to_the_original_voters(self):
        proof = self.verify()
        self.assertEqual(proof['original_cluster_id'], str(CLUSTER))
        self.assertEqual(proof['failed_member'], NAMES[0])
        self.assertEqual(proof['successor_leader_id'], str(VOTERS[2]))
        self.assertEqual(proof['surviving_voters'], {URLS[i]: str(VOTERS[i]) for i in (1, 2)})
        self.assertEqual(proof['before_write']['revision'], 100)
        self.assertEqual(proof['after_write']['revision'], 140)
        between = proof['progress_before_worker_fault']
        worker = between['workers']['other']
        self.assertEqual(between['sample_window_monotonic_ns'], [32 * SECOND, 50 * SECOND])
        self.assertEqual((worker['successful_ticks'], worker['motion_rows_acknowledged']), (17, 30))

    def test_rejects_wrong_leader_replaced_voter_or_wrong_receipt_identity(self):
        baseline = deepcopy(self.fault)
        for expected, update in (
            ('not the Leader', lambda: self.fault.update(before=status((0, 1, 2), 2))),
            ('original quorum', lambda: self.fault['after']['statuses'][0]['Status']['header'].update(member_id=812)),
            ('intended original voter', lambda: self.fault['retained_reads'][URLS[1]]['header'].update(member_id=VOTERS[2])),
            ('expected voters', lambda: self.fault['before_write']['reads'].pop(URLS[0])),
            ('acknowledged write', lambda: self.fault['after_write']['reads'][URLS[1]]['kvs'][0].update(mod_revision=160)),
            ('do not bracket', lambda: self.fault.update(after=status((1, 2), 2, 150))),
        ):
            with self.subTest(expected=expected):
                self.fault = deepcopy(baseline)
                update()
                with self.assertRaisesRegex(ValueError, expected):
                    self.verify()

    def test_rejects_wrong_process_clock_and_inter_fault_window(self):
        baseline = deepcopy(self.fault)
        for expected, update in (
            ('recorded vote target', lambda: self.fault.update(pid=200)),
            ('before the subsequent Worker', lambda: self.fault.update(recovered_monotonic_ns=51 * SECOND)),
            ('wall/monotonic', lambda: self.fault.update(fault_wall_unix_ns=OFFSET + 31 * SECOND + SECOND // 2)),
            ('loaded schedule', lambda: self.fault.update(fault_started_monotonic_ns=28 * SECOND)),
        ):
            with self.subTest(expected=expected):
                self.fault = deepcopy(baseline)
                update()
                with self.assertRaisesRegex(ValueError, expected):
                    self.verify()
        self.fault = baseline
        self.operator['source_pid'] = self.fault['pid']
        with self.assertRaisesRegex(ValueError, 'process separate'):
            self.verify()

    def test_requires_one_unaffected_worker_to_prove_ticks_and_motion_inside_the_window(self):
        self.operator['unaffected_workers'] += ['second']
        self.scrapes[2]['motion_batches']['rows_acknowledged'] = 130
        self.scrapes.extend([tick('second', 33 * SECOND, 34 * SECOND, 100, 5, 130),
                             tick('second', 47 * SECOND, 48 * SECOND, 101, 6, 160)])
        with self.assertRaisesRegex(ValueError, 'no unaffected Worker acknowledges motion and successful ticks'):
            self.verify()

    def test_soak_requires_each_fault_inside_its_scheduled_slot(self):
        self.operator['mode'] = STICKY_25K_SOAK_MODE
        self.bot[1] = OFFSET + 610 * SECOND
        with self.assertRaisesRegex(ValueError, 'loaded schedule'):
            self.verify()

        self.fault.update(fault_started_monotonic_ns=250 * SECOND, fault_completed_monotonic_ns=251 * SECOND,
                          recovered_monotonic_ns=252 * SECOND, fault_wall_unix_ns=OFFSET + 251 * SECOND)
        self.timing['fault_started_ns'] = 370 * SECOND
        self.scrapes = [tick('other', 253 * SECOND, 254 * SECOND, 100, 1, 130),
                        tick('other', 367 * SECOND, 368 * SECOND, 120, 4, 160)]
        proof = self.verify()
        self.assertEqual(proof['progress_before_worker_fault']['sample_window_monotonic_ns'],
                         [252 * SECOND, 370 * SECOND])

        self.timing['fault_started_ns'] = 376 * SECOND
        with self.assertRaisesRegex(ValueError, 'missed its assigned load slot'):
            self.verify()
        self.timing['fault_started_ns'] = 370 * SECOND
        self.fault.update(fault_started_monotonic_ns=256 * SECOND, fault_completed_monotonic_ns=257 * SECOND,
                          recovered_monotonic_ns=258 * SECOND, fault_wall_unix_ns=OFFSET + 257 * SECOND)
        self.scrapes[0] = tick('other', 259 * SECOND, 260 * SECOND, 100, 1, 130)
        with self.assertRaisesRegex(ValueError, 'missed its assigned load slot'):
            self.verify()

    def test_invocation_pins_leader_first_and_v2_flags(self):
        base = ['--mode', 'sticky-cross-all', '--output', '/evidence', '--sticky-motion-pages', '--guarded-motion-v2']
        verify_placement_command([*base, '--leader-first'], 'sticky-cross-all', True,
                                 guarded_motion_v2=True, leader_first=True)
        for command, kwargs in ((base, {'guarded_motion_v2': True, 'leader_first': True}),
                                ([*base, '--leader-first'], {'guarded_motion_v2': True}),
                                ([*base, '--leader-first=true'], {'guarded_motion_v2': True, 'leader_first': True})):
            with self.subTest(command=command, kwargs=kwargs), self.assertRaisesRegex(ValueError, 'recorded command'):
                verify_placement_command(command, 'sticky-cross-all', True, **kwargs)
        with self.assertRaisesRegex(ValueError, '--leader-first requires'):
            verify_placement_command(base, 'sticky-cross-all', True, leader_first=True)


if __name__ == '__main__':
    unittest.main()
