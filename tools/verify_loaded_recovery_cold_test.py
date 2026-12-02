import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import loaded_recovery_experiment as driver
from loaded_recovery_modes import (
    STANDBY_COLD_READ_BATCHES as BATCHES, STANDBY_COLD_READ_BEFORE as BEFORE,
    STANDBY_COLD_READ_CONFIGS as CONFIGS, STANDBY_COLD_READ_FIELD as FIELD, STANDBY_COLD_READ_FLAG as FLAG,
    STANDBY_COLD_READ_GAUGE as GAUGE, STICKY_25K_SOAK_MODE as MODE,
)
from verify_loaded_recovery import (
    verify_cold_read_offer, verify_cold_read_samples, verify_placement_command, verify_worker_commands,
)
from worker_cadence import _worker_metrics


class StandbyColdReadTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name)
        self.operator = {
            'mode': MODE, 'source': 'one', 'successor': 'standby', 'unaffected_workers': ['two'], FIELD: 3,
            'standby_cold_before_sample': {'started_ns': 25, 'ended_ns': 26},
            'successor_guarded_sample': {'started_ns': 65, 'ended_ns': 66},
        }
        self.build = {FIELD: 3, 'fixture_sha256': {'worker_cadence.py': 'f' * 64}}
        self.recovery = {'world': 'world', 'space': 'space', 'cell': 'cell', 'source': 'one', 'successor': 'standby',
                         'successor_after': {'incarnation': 'standby-1'},
                         'endpoints': {'source': 'http://127.0.0.1:101', 'successor': 'http://127.0.0.1:103'}}
        self.timing = {'fault_started_ns': 30, 'recovery_process_exited_ns': 50, 'recovered_ns': 49,
                       'bot_exited_ns': 80, 'offset_samples_ns': [1000]}
        self.leader = {'original_voters': {f'http://127.0.0.1:{n}': n for n in (1, 2, 3)},
                       'recovered_monotonic_ns': 20}
        self.shared = {'world': 'world', 'secret': '[REDACTED]'}
        self.commands = {node: [
            '/fixture/bin/worldd', '-mesh', '/bench-data/a/standby-mesh.json' if node == 'standby' else '/bench-data/a/mesh.json',
            '-node', node, '-listen', f'127.0.0.1:{i}', '-advertise', f'http://127.0.0.1:{i}',
            '-ops-listen', f'127.0.0.1:{i + 100}', '-store', ','.join(self.leader['original_voters']),
        ] for i, node in enumerate(('one', 'two', 'standby'), 101)}
        self.configs = {'shared': {'path': '/bench-data/a/mesh.json', 'settings': self.shared},
                        'standby': {'path': '/bench-data/a/standby-mesh.json', 'settings': self.shared | {FIELD: 3}}}
        self.write_json('worker-commands.json', self.commands)
        self.write_json(CONFIGS, self.configs)
        self.metric(BEFORE, 0)
        self.metric('successor-after-recovery.prom', 38)
        (self.path / 'source-at-permit.prom').write_text('')
        self.rows = [self.sample('one', 22), self.sample('two', 23), self.sample('standby', 26, 0),
                     self.sample('standby', 51, 38), self.sample('standby', 67, 38)]

    def write_json(self, name, value):
        (self.path / name).write_text(json.dumps(value))

    def metric(self, name, count, *, incarnation='standby-1', gauge=3):
        (self.path / name).write_text(
            f'dwe_world_worker_info{{world="world",space="space",node="standby",cell="cell",incarnation="{incarnation}"}} 1\n'
            f'{GAUGE} {gauge}\n{BATCHES} {count}\n')

    def sample(self, worker, time, batches=None):
        row = {'worker': worker, 'started_monotonic_ns': time, 'ended_monotonic_ns': time,
               'started_unix_ns': 1000 + time, 'ended_unix_ns': 1000 + time}
        if batches is not None:
            row[FIELD] = {'configured': 3, 'batches': batches}
        return row

    def verify(self):
        (self.path / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in self.rows))
        verify_cold_read_offer(self.path, self.build, self.operator, 3, guarded_motion_v2=True)
        return verify_cold_read_samples(self.path, self.operator, self.recovery, self.timing, self.leader,
                                       (1010, 1080), 3, standby_writes=False)

    def test_standby_only_configuration_and_confirmed_parallel_batches(self):
        result = self.verify()
        self.assertEqual(result['configured'], 3)
        self.assertEqual(result['before']['batches'], 0)
        self.assertEqual(result['acknowledged_parallel_batches'], 38)
        self.assertEqual(result['primary_samples_without_opt_in'], {'one': 1, 'two': 1})
        self.assertEqual(result['activated_standby_samples'], 2)
        self.commands['standby'].append('-etcd-leader-write-preference')
        self.write_json('worker-commands.json', self.commands)
        verify_worker_commands(self.path, self.operator, self.recovery, self.leader, standby_writes=True, cold_read=3)

    def test_rejects_missing_parallel_work_and_wrong_standby_or_primary_metrics(self):
        for kwargs, message in (({'count': 0}, 'zero baseline'),
                               ({'count': 38, 'incarnation': 'new'}, 'incarnation'),
                               ({'count': 38, 'gauge': 4}, 'different cold-read')):
            with self.subTest(kwargs=kwargs):
                self.metric('successor-after-recovery.prom', **kwargs)
                with self.assertRaisesRegex(ValueError, message):
                    self.verify()
        self.metric('successor-after-recovery.prom', 38)
        self.rows[1][FIELD] = {'configured': 3, 'batches': 0}
        with self.assertRaisesRegex(ValueError, 'also emitted'):
            self.verify()

    def test_rejects_another_workers_config_and_nonidentical_settings(self):
        command = copy.deepcopy(self.commands)
        command['two'][2] = self.commands['standby'][2]
        self.write_json('worker-commands.json', command)
        with self.assertRaisesRegex(ValueError, 'staged config'):
            self.verify()
        self.write_json('worker-commands.json', self.commands)
        self.configs['standby']['settings']['world'] = 'other'
        self.write_json(CONFIGS, self.configs)
        with self.assertRaisesRegex(ValueError, 'differ only'):
            self.verify()

    def test_option_and_manifest_bind_the_precise_workload(self):
        with self.assertRaisesRegex(ValueError, 'explicit fixture option'):
            verify_cold_read_offer(self.path, {}, {'mode': MODE}, None, guarded_motion_v2=True)
        for name in (BEFORE, CONFIGS):
            (self.path / name).unlink()
        verify_cold_read_offer(self.path, {}, {'mode': MODE}, None, guarded_motion_v2=True)
        with self.assertRaisesRegex(ValueError, 'staged Worker metric sampler'):
            verify_cold_read_offer(self.path, {FIELD: 3}, self.operator, 3, guarded_motion_v2=True)
        argv = ['--mode', MODE, '--output', '/evidence', '--sticky-motion-pages', '--guarded-motion-v2',
                '--leader-first', '--mmo-round-recovery', FLAG, '3']
        verify_placement_command(argv, MODE, True, guarded_motion_v2=True, leader_first=True,
                                 mmo_round_recovery=True, standby_cold_read_parallelism=3)
        with self.assertRaisesRegex(ValueError, 'expected placement'):
            verify_placement_command(argv, MODE, True, guarded_motion_v2=True, leader_first=True,
                                     mmo_round_recovery=True, standby_cold_read_parallelism=2)

    def test_driver_shell_and_prometheus_binding(self):
        def docker_check(args, **kwargs):
            return args[-1] if args[2] == 'create' else args[-1].rsplit('-', 1)[0]
        with (patch.object(driver, 'check', side_effect=docker_check),
              patch.object(driver, 'cleanup'),
              patch.object(driver.subprocess, 'run') as run):
            run.return_value.returncode = 0
            driver.run_case(self.path, self.path, MODE, sticky_motion_pages=True, guarded_motion_v2=True,
                            leader_first=True, mmo_round_recovery=True, standby_cold_read_parallelism=3)
            self.assertEqual(run.call_args.args[0][-2:], [FLAG, '3'])
        parsed = _worker_metrics(f'dwe_world_ticks_total 5\ndwe_world_tick_failures_total 0\n{GAUGE} 3\n{BATCHES} 38\n'.encode())
        self.assertEqual(parsed[FIELD], {'configured': 3, 'batches': 38})
