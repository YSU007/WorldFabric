from contextlib import redirect_stderr
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import UUID

import loaded_recovery_experiment as driver
import loaded_recovery_fixture as fixture
from verify_loaded_recovery import main as verify_cli, verify_bot, verify_placement_command


MODE = 'sticky-cross-all'
FLAG = '--mmo-round-recovery'
OPERATOR_PREFIX = ['--sticky-motion-pages', '--guarded-motion-v2', '--leader-first']
SECOND = 1_000_000_000


class LoadedRoundRecoveryEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.report = {'input_replays': 8, 'inputs_recovered': 3, 'frame_replays': 2, 'frames_recovered': 1}
        self.schedule = {'started': 2, 'missed': 0, 'interrupted': 0, 'overran_slot': 0}
        self.settings = {'round_interval_ns': 5 * SECOND, 'duration_requested_ns': 10 * SECOND,
                         'rounds_requested': 2, 'rounds_completed': 2}
        self.operations = {'input': {'attempts': 7, 'errors': 1}, 'observe': {'attempts': 4, 'errors': 1},
                           'observation_frame': {'attempts': 2, 'errors': 1}}
        self.bot = {'os': 'linux', 'scenario': 'mmo', 'backend': 'mesh', 'paced': True,
                    'git_commit': 'fixture', 'git_modified': False, 'workload_started_unix_ns': 3 * SECOND,
                    'workload_ended_unix_ns': 13 * SECOND, 'entities_requested': 32, 'entities_spawned': 32,
                    'setup': {'errors': 0}, 'movers': 4, 'observers': 2, 'world_nodes': 2, 'seed': 42,
                    'tick_interval_ns': 50_000_000, 'parallelism': 4, 'distribution': 'cross-all',
                    'workload': {'elapsed_ns': 10 * SECOND, 'errors': 3, 'attempts': 13,
                                 'operations': self.operations},
                    'round_schedule': self.schedule, 'mmo_round_recovery': self.report, **self.settings}
        self.operator = {'bot_start_marker_unix_ns': 3 * SECOND, 'bot_exit_code': 0, 'mmo_round_recovery': True}
        self.offered = {**self.settings, **self.schedule, 'expected_input_attempts': 8, 'input_attempts': 7,
                        'failures': ['unoffered inputs']}

    def verify(self, enabled=True):
        return verify_bot(self.bot, {'commit': 'fixture'}, self.operator, self.offered, mmo_round_recovery=enabled)

    def test_archives_separate_wire_replays_without_changing_logical_metrics(self):
        verified = self.verify()
        self.assertEqual(verified['mmo_round_recovery'], self.report)
        self.assertEqual(verified['operations'], self.operations)
        self.assertEqual(verified['input_target'], 8)
        self.assertEqual(verified['errors'], 3)
        self.assertIn('unoffered_inputs', verified['issues'])
        self.bot['mmo_round_recovery'] = dict.fromkeys(self.report, 0)
        self.assertEqual(self.verify()['mmo_round_recovery'], dict.fromkeys(self.report, 0))
        del self.bot['mmo_round_recovery']
        del self.operator['mmo_round_recovery']
        self.assertNotIn('mmo_round_recovery', self.verify(enabled=False))
        with self.assertRaisesRegex(ValueError, 'must select'):
            self.verify()

    def test_rejects_mismatched_flag_and_unverifiable_replay_counts(self):
        with self.assertRaisesRegex(ValueError, 'must select'):
            self.verify(enabled=False)
        self.operator['mmo_round_recovery'] = False
        with self.assertRaisesRegex(ValueError, 'must select'):
            self.verify()
        self.operator['mmo_round_recovery'] = True
        missing = deepcopy(self.report)
        del missing['frame_replays']
        for replacement, error in (
            (missing, 'four nonnegative'),
            (self.report | {'inputs_recovered': False}, 'four nonnegative'),
            (self.report | {'frame_replays': -1}, 'four nonnegative'),
            (self.report | {'inputs_recovered': 7}, 'final logical successes'),
            (self.report | {'frames_recovered': 2}, 'final logical successes'),
            (self.report | {'frame_replays': 0}, 'replay traffic'),
        ):
            with self.subTest(replacement=replacement), self.assertRaisesRegex(ValueError, error):
                self.bot['mmo_round_recovery'] = replacement
                self.verify()
        self.bot['mmo_round_recovery'] = self.report
        self.operations['observation_frame']['attempts'] = 3
        self.bot['workload']['attempts'] = 14
        with self.assertRaisesRegex(ValueError, 'more logical frames'):
            self.verify()
        self.operations['observation_frame']['attempts'] = 2
        self.operations['observe']['attempts'] = 5
        with self.assertRaisesRegex(ValueError, 'more logical observations'):
            self.verify()

    def test_driver_and_verifier_bind_exact_flag_to_recorded_invocation(self):
        token = 'dwe-loaded-recovery-' + '1' * 32
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            with (patch.object(driver.uuid, 'uuid4', return_value=UUID('1' * 32)),
                  patch.object(driver, 'check', side_effect=lambda argv, **_: argv[-1] if argv[2] == 'create' else token),
                  patch.object(driver, 'cleanup'), patch.object(driver.subprocess, 'run') as run):
                run.return_value.returncode = 0
                self.assertEqual(driver.run_case(directory / 'fixture', directory, MODE, sticky_motion_pages=True,
                    guarded_motion_v2=True, leader_first=True, mmo_round_recovery=True), 0)
            command = json.loads((directory / 'command.json').read_text())
            self.assertEqual(command[-4:], [*OPERATOR_PREFIX, FLAG])
            options = {'guarded_motion_v2': True, 'leader_first': True}
            verify_placement_command(command, MODE, True, **options, mmo_round_recovery=True)
            for wrong in (command[:-1], [*command[:-1], FLAG + '=true'], [FLAG, *command]):
                with self.assertRaisesRegex(ValueError, 'recorded command'):
                    verify_placement_command(wrong, MODE, True, **options, mmo_round_recovery=True)
            with self.assertRaisesRegex(ValueError, 'recorded command'):
                verify_placement_command(command, MODE, True, **options)

    def test_rejects_opt_in_without_leader_first_before_io(self):
        with TemporaryDirectory() as temporary:
            missing = Path(temporary) / 'not-created'
            cases = [(driver.main, ['driver', '--source', str(missing), '--output', str(missing), '--etcd', str(missing),
                                    '--mode', MODE, FLAG]),
                     (fixture.main, ['fixture', '--output', str(missing), '--mode', MODE, FLAG]),
                     (verify_cli, ['verify', str(missing), str(missing), MODE, FLAG])]
            for function, argv in cases:
                with (self.subTest(function=function), patch('sys.argv', argv), redirect_stderr(StringIO()) as errors,
                      self.assertRaises(SystemExit) as exited):
                    function()
                self.assertEqual(exited.exception.code, 2)
                self.assertIn(FLAG + ' requires --leader-first', errors.getvalue())
                self.assertFalse(missing.exists())


if __name__ == '__main__':
    unittest.main()
