#!/usr/bin/env python3

import copy
import json
from pathlib import Path
import tempfile
import unittest

from verify_loaded_recovery import (
    evidence_digests, verify_case, verify_placement_command, verify_standby_write_preference,
)


class StandbyWriteEvidenceTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name) / 'sticky-cross-25k-soak'
        self.directory.mkdir()
        self.operator = {
            'mode': self.directory.name, 'source': 'one', 'successor': 'standby',
            'unaffected_workers': ['two'], 'timer_observed_monotonic_ns': 60,
            'standby_preference_samples': {
                'before': {'started_ns': 25, 'ended_ns': 26},
                'after': {'started_ns': 50, 'ended_ns': 55},
            },
        }
        self.recovery = {
            'source': 'one', 'successor': 'standby', 'world': 'world', 'space': 'space', 'cell': 'cell',
            'successor_after': {'incarnation': 'replacement'},
            'endpoints': {'source': 'http://127.0.0.1:101', 'successor': 'http://127.0.0.1:103'},
        }
        self.timing = {'fault_started_ns': 30, 'recovery_process_exited_ns': 49}
        endpoints = {f'http://127.0.0.1:{port}': port for port in (1, 2, 3)}
        self.leader_fault = {'original_voters': endpoints, 'recovered_monotonic_ns': 20}
        self.commands = {}
        for i, node in enumerate(('one', 'two', 'standby'), 101):
            self.commands[node] = [
                '/fixture/bin/worldd', '-mesh', '/bench-data/a/mesh.json', '-node', node, '-listen', f'127.0.0.1:{i}',
                '-advertise', f'http://127.0.0.1:{i}', '-ops-listen', f'127.0.0.1:{i + 100}',
                '-store', ','.join(endpoints),
            ]
        self.commands['standby'].append('-etcd-leader-write-preference')
        self.write_commands()
        self.sample('before', 1)
        self.sample('after', 77)

    def write_commands(self, commands=None):
        (self.directory / 'worker-commands.json').write_text(json.dumps(self.commands if commands is None else commands))

    def sample(self, phase, acknowledgements, *, incarnation='replacement', enabled=1, active=1):
        (self.directory / f'standby-writes-{phase}.prom').write_text(
            f'dwe_world_worker_info{{world="world",space="space",node="standby",cell="cell",incarnation="{incarnation}"}} 1\n'
            f'dwe_world_etcd_leader_write_preference_enabled {enabled}\n'
            f'dwe_world_etcd_leader_write_hint_active {active}\n'
            f'dwe_world_etcd_leader_preferred_write_acks_total {acknowledgements}\n')

    def verify(self, source_metrics=()):
        return verify_standby_write_preference(
            self.directory, self.operator, self.recovery, self.timing, self.leader_fault, source_metrics)

    def test_recovery_collects_scoped_route_and_monotonic_counter(self):
        proof = self.verify()
        self.assertEqual(proof['before'], {'sample_monotonic_ns': [25, 26], 'preferred_write_acks': 1})
        self.assertEqual(proof['after'], {'sample_monotonic_ns': [50, 55], 'preferred_write_acks': 77})
        self.assertEqual(proof['preferred_write_ack_delta'], 76)

    def test_commands_only_select_preference_on_the_standby(self):
        for name, node, edit in (
            ('accidental shared flag', 'two', lambda argv: argv.append('-etcd-leader-write-preference')),
            ('missing standby flag', 'standby', lambda argv: argv.pop()),
            ('different config', 'standby', lambda argv: argv.__setitem__(2, '/bench-data/b/mesh.json')),
            ('different owner', 'standby', lambda argv: argv.__setitem__(4, 'two')),
            ('different voter', 'standby', lambda argv: argv.__setitem__(12, 'http://127.0.0.1:5')),
        ):
            with self.subTest(name=name):
                commands = copy.deepcopy(self.commands)
                edit(commands[node])
                self.write_commands(commands)
                with self.assertRaisesRegex(ValueError, 'standby Worker|voting endpoints|shared Worker configuration'):
                    self.verify()
        self.write_commands({'standby': self.commands['standby']})
        with self.assertRaisesRegex(ValueError, 'cover the fixture Workers'):
            self.verify()

    def test_rejects_source_using_the_standby_policy(self):
        with self.assertRaisesRegex(ValueError, 'source Worker'):
            self.verify(['dwe_world_etcd_leader_write_preference_enabled 1'])

    def test_rejects_unbound_or_inactive_successor_and_nonincreasing_counter(self):
        for settings, message in (
            ({'incarnation': 'different'}, 'incarnation'),
            ({'enabled': 0}, 'active Leader'),
            ({'active': 0}, 'active Leader'),
        ):
            with self.subTest(settings=settings):
                self.sample('after', 77, **settings)
                with self.assertRaisesRegex(ValueError, message):
                    self.verify()
        for count in (0, 1):
            self.sample('after', count)
            with self.assertRaisesRegex(ValueError, 'acknowledgements'):
                self.verify()

    def test_rejects_incorrect_sample_phases(self):
        for phase, bounds in (
            ('before', {'started_ns': 19, 'ended_ns': 25}),
            ('before', {'started_ns': 25, 'ended_ns': 31}),
            ('after', {'started_ns': 48, 'ended_ns': 50}),
            ('after', {'started_ns': 50, 'ended_ns': 61}),
        ):
            with self.subTest(phase=phase, bounds=bounds):
                prior = self.operator['standby_preference_samples'][phase]
                self.operator['standby_preference_samples'][phase] = bounds
                with self.assertRaisesRegex(ValueError, f'sample {phase}'):
                    self.verify()
                self.operator['standby_preference_samples'][phase] = prior

    def test_operator_cannot_advertise_unrequested_policy(self):
        self.operator['standby_leader_writes'] = True
        (self.directory / 'operator.json').write_text(json.dumps(self.operator))
        with self.assertRaisesRegex(ValueError, 'different standby write preference'):
            verify_case(self.directory, {}, sticky_motion_pages=True, guarded_motion_v2=True,
                        leader_first=True, mmo_round_recovery=True)

    def test_fixture_command_verifies_declared_policy(self):
        mode = self.directory.name
        args = ['--mode', mode, '--output', '/evidence', '--sticky-motion-pages', '--guarded-motion-v2',
                '--leader-first', '--mmo-round-recovery']
        options = dict(guarded_motion_v2=True, leader_first=True, mmo_round_recovery=True)
        flag = '--standby-leader-writes'
        verify_placement_command([*args, flag], mode, True, standby_leader_writes=True, **options)
        with self.assertRaisesRegex(ValueError, 'expected placement'):
            verify_placement_command([*args, flag], mode, True, **options)
        with self.assertRaisesRegex(ValueError, 'expected placement'):
            verify_placement_command([flag, *args, flag], mode, True, standby_leader_writes=True, **options)
        with self.assertRaisesRegex(ValueError, 'requires --leader-first'):
            verify_placement_command(args, mode, True, standby_leader_writes=True)

    def test_raw_proof_files_are_required_only_for_new_policy(self):
        proof = self.directory / 'raw'
        proof.mkdir()
        historical = ('storage-layout.json', 'operator.json', 'fixture.exit', 'bot-report.json', 'bot-schedule.json',
                      'source-at-permit.prom', 'worker-ticks.jsonl', 'etcd-layout.json', 'recovery/recovery.json',
                      'recovery/client-probes.jsonl', 'recovery/armed.json', 'recovery/fault-request',
                      'recovery/fault-permit.json', 'recovery/fault-applied')
        extra = ('worker-commands.json', 'standby-writes-before.prom', 'standby-writes-after.prom')
        for name in historical + extra:
            path = proof / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(name)
        self.assertEqual(set(evidence_digests(proof, [])), set(historical))
        self.assertEqual(set(evidence_digests(proof, [], standby_leader_writes=True)), set(historical + extra))
