from argparse import Namespace
from contextlib import redirect_stderr, redirect_stdout
from copy import deepcopy
from decimal import Decimal
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from wal_media_experiment import docker_build_target
from unittest.mock import patch

import capacity
import etcd_compaction
import verify_wal_media as verify
import wal_media_experiment as driver
from worker_cadence import _worker_metrics


MODE = "durable-cross-10k"
FLAG = "--durable-sticky-ownership"
DELTA = "--sticky-motion-marker-delta"
PREFETCH = "--sticky-motion-marker-prefetch"
COMPARE_PAGES = "--compare-motion-pages"
PAGES = "--sticky-motion-pages"
PAGE_GUARDS = "--sticky-motion-page-guards"


def standard_mmo_report(seconds):
    duration = seconds * verify.NS
    rounds = len(range(0, seconds, 5))
    inputs = sum(1_000 for _ in range(rounds))
    operations = {kind: {'attempts': attempts, 'errors': 0}
                  for kind, attempts in (('input', inputs), ('observe', inputs),
                                         ('profile_tick', rounds), ('observation_frame', rounds))}
    schedule = {'started': rounds, 'missed': 0, 'interrupted': 0, 'overran_slot': 0}
    pacing = dict(round_interval_ns=5 * verify.NS, rounds_requested=rounds,
                  rounds_completed=rounds, duration_requested_ns=duration)
    run = dict(scenario='mmo', backend='mesh', distribution='cross-all', simulation_mode='hybrid',
               bounds={'Min': {'X': 0, 'Y': 0}, 'Max': {'X': 4096, 'Y': 4096}}, chunk_size=16,
               cells=8, world_nodes=8, ingress_endpoints=8, entities_requested=10_000,
               entities_spawned=10_000, observers=1_000, movers=1_000, batch_aoi=True,
               aoi_limit=512, parallelism=16, seed=42, tick_interval_ns=50_000_000,
               paced=True, round_schedule=schedule, **pacing)
    run['workload'] = dict(errors=0, elapsed_ns=duration, operations=operations,
                           attempts=sum(row['attempts'] for row in operations.values()))
    run['setup'] = {'errors': 0, 'operations': {kind: {'attempts': attempts, 'errors': 0}
                                               for kind, attempts in (('discover', 1), ('join_player', 1_000),
                                                                      ('spawn_npc', 9_000))}}
    return run, dict(max_allowed_start_lag_ms=250, max_start_lag_ns=83_000_000, failures=[],
                     expected_input_attempts=inputs, input_attempts=inputs, **schedule, **pacing)


class DockerBuildTargetTests(unittest.TestCase):
    def test_capacity_fixture_follows_the_docker_daemon_linux_architecture(self):
        for name, target in (("aarch64", "arm64"), ("arm64", "arm64"), ("x86_64", "amd64"), ("amd64", "amd64")):
            with self.subTest(name=name):
                self.assertEqual(docker_build_target(f"29.0 linux {name} Docker Lab"), target)
        for info in ("29.0 windows x86_64", "29.0 linux ppc64le", "missing"):
            with self.subTest(info=info):
                with self.assertRaisesRegex(ValueError, "Linux arm64 or amd64"):
                    docker_build_target(info)


class NativeCompactionTuningTests(unittest.TestCase):
    def test_exact_capacity_command_and_manifest_include_only_requested_overrides(self):
        control = driver.mmo_capacity_args(MODE, retention_seconds=60)
        base = {'auto_compaction': {'retention_seconds': 60}}
        for keys, settings, extra in (
            ({'compaction_batch_limit': 650}, {'batch_limit': 650}, ['--etcd-compaction-batch-limit', '650']),
            ({'compaction_sleep_ms': 5}, {'sleep_ms': 5}, ['--etcd-compaction-sleep-ms', '5']),
            ({'compaction_batch_limit': 650, 'compaction_sleep_ms': 5}, {'batch_limit': 650, 'sleep_ms': 5},
             ['--etcd-compaction-batch-limit', '650', '--etcd-compaction-sleep-ms', '5']),
        ):
            with self.subTest(settings=settings):
                command = driver.mmo_capacity_args(MODE, retention_seconds=60, **keys)
                self.assertEqual(command, [*control, *extra])
                layout = {**base, 'compaction_tuning': settings}
                verify.check_cross_10k_command(command, layout, {}, False, **keys)
                with self.assertRaisesRegex(ValueError, 'manifest differ'):
                    verify.check_cross_10k_command(command, base, {}, False, **keys)
                with self.assertRaisesRegex(ValueError, 'manifest differ'):
                    verify.check_cross_10k_command(command, layout, {}, False)
                for forged in (control, [*command, *extra], [*command[:-1], '99']):
                    with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                        verify.check_cross_10k_command(forged, layout, {}, False, **keys)
        with self.assertRaisesRegex(ValueError, 'manifest differ'):
            verify.check_cross_10k_command(control, {**base, 'compaction_tuning': {'sleep_ms': True}}, {}, False,
                                           compaction_sleep_ms=1)
        with self.assertRaisesRegex(ValueError, 'manifest differ'):
            verify.check_cross_10k_command(control, {**base, 'compaction_tuning': {}}, {}, False)

    def test_exact_native_launch_rejects_missing_duplicates_aliases_and_wrong_values(self):
        flags = ['--compaction-batch-limit', '650', '--compaction-sleep-interval', '5ms']
        config = {'batch_limit': 650, 'sleep_ms': 5}
        etcd_compaction.check_native_launch(['etcd', *flags], config)
        etcd_compaction.check_native_launch(['etcd', '--enable-grpc-gateway=true'], {})
        for forged in ([], ['--compaction-batch-limit', '650'], [*flags, '--compaction-sleep-interval', '5ms'],
                       ['--compaction-batch-limit=650', *flags[2:]],
                       [*flags, '--experimental-compaction-sleep-interval', '1ms'],
                       [*flags[:3], '6ms']):
            with self.assertRaisesRegex(ValueError, 'native etcd launch disagrees'):
                etcd_compaction.check_native_launch(['etcd', *forged], config)
        with self.assertRaisesRegex(ValueError, 'native etcd launch disagrees'):
            etcd_compaction.check_native_launch(['etcd', *flags], {})

    def test_cluster_requires_matching_compaction_settings_in_every_logged_launch(self):
        members = [{'name': f'capacity-{i}', 'client': f'client-{i}', 'peer': f'peer-{i}',
                    'wal_dir': f'/wal/fixture/capacity-{i}'} for i in range(3)]
        for batch in (None, 1500):
            compaction = etcd_compaction.tuning(batch_limit=batch, sleep_ms=5)
            layout = {'configured_members': members, 'compaction_tuning': compaction, 'wal_root': '/wal'}
            with self.subTest(batch=batch), TemporaryDirectory() as directory:
                root = Path(directory)
                for i, member in enumerate(members):
                    name, local = member['name'], str(i)
                    data = f'/data/{name}'
                    identity = {'cluster-id': 'cluster', 'local-member-id': local}
                    startup = {'msg': 'starting an etcd server', 'name': name, 'advertise-client-urls': [member['client']],
                               'initial-cluster-state': 'new', 'member-initialized': False, 'wal-dir': member['wal_dir'],
                               'data-dir': data, 'etcd-version': '3.7.1', 'git-sha': 'fixture'}
                    added = [{'msg': 'added member', **identity, 'added-peer-is-learner': False,
                              'added-peer-id': str(index), 'added-peer-peer-urls': [peer['peer']]}
                             for index, peer in enumerate(members)]
                    journal = [{'msg': 'starting local member', **identity}, startup, *added,
                               {'msg': 'Running: ', 'args': ['etcd', '--wal-dir', member['wal_dir'],
                                                             *etcd_compaction.native_args(compaction)]},
                               {'msg': 'opened backend db', 'path': f'{data}/member/snap/db'}]
                    log = root / f'etcd-{name}.log'
                    log.write_text(''.join(json.dumps(row) + '\n' for row in journal))
                self.assertEqual(verify.check_cluster(root, layout, False)['cluster_id'], 'cluster')
                for member in members:
                    name = member['name']
                    log = root / f'etcd-{name}.log'
                    original = log.read_text()
                    for bad in ('"10ms"', '"5ms", "--unsafe-no-fsync"'):
                        log.write_text(original.replace('"5ms"', bad))
                        with self.assertRaisesRegex(ValueError, name + ': native etcd launch disagrees' if bad == '"10ms"'
                                                    else name + ' launch did not retain the native WAL sync'):
                            verify.check_cluster(root, layout, False)
                    log.write_text(original)

    def test_invalid_tuning_fails_before_fixture_setup(self):
        with TemporaryDirectory() as temp:
            output = str(Path(temp) / 'out')
            entrances = (
                (capacity.main, ['capacity', '--output', output]),
                (driver.main, ['driver', '--source', temp, '--etcd', output, '--output', output, '--mode', 'pilot']),
                (verify.main, ['verify', temp, output, 'A1']),
            )
            for entry, command in entrances:
                for flags, detail in (
                    (['--etcd-compaction-batch-limit', '0'], 'must be a positive integer'),
                    (['--etcd-compaction-sleep-ms', '0'], 'must be a positive integer'),
                    (['--etcd-compaction-sleep-ms', '9999999999999'], 'must be a positive integer'),
                    (['--etcd-compaction-batch-limit', '650'], 'etcd compaction tuning requires'),
                ):
                    with (self.subTest(flags=flags, entry=entry), patch('sys.argv', command + flags),
                          redirect_stderr(StringIO()) as stderr, self.assertRaises(SystemExit) as failed):
                        entry()
                    self.assertEqual(failed.exception.code, 2)
                    self.assertIn(detail, stderr.getvalue())
                    self.assertFalse(Path(output).exists())


class StickyMMOCapacityTests(unittest.TestCase):
    def test_motion_page_arms_share_the_fixed_offer_and_compatible_tuning(self):
        settings = dict(durable_sticky_ownership=True, etcd_leader_read_preference=True, duration_seconds=600,
                        retention_seconds=30, quota_backend_bytes=6 << 30)
        legacy = driver.mmo_capacity_args(MODE, **settings)
        control = driver.mmo_capacity_args(MODE, compare_motion_pages=True, **settings)
        treatment = driver.mmo_capacity_args(MODE, compare_motion_pages=True, sticky_motion_pages=True, **settings)
        removed = {'--fused-work-tick-read', '--revision-hinted-work-tick-read',
                   '--durable-handoff-batch', '--durable-target-commit'}
        self.assertTrue(removed <= set(legacy))
        self.assertEqual(control, [flag for flag in legacy if flag not in removed] + [COMPARE_PAGES])
        self.assertEqual(treatment, [*control, PAGES])
        self.assertIn('--revisioned-work-index', control)
        layout = {'auto_compaction': {'retention_seconds': 30}, 'quota_backend_bytes': 6 << 30}
        for command, active in ((control, False), (treatment, True)):
            report = {'etcd_leader_read_preference': True, 'compare_motion_pages': True, 'sticky_motion_pages': active}
            with self.subTest(active=active):
                verify.check_cross_10k_command(command, layout, report, True, duration_seconds=600,
                                               compare_motion_pages=True, sticky_motion_pages=active)
                for bad in (legacy, (control if active else treatment), [*command, COMPARE_PAGES],
                            [*command, '--fused-work-tick-read'], [*command, '--durable-motion-ack-velocity']):
                    with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                        verify.check_cross_10k_command(bad, layout, report, True, duration_seconds=600,
                                                       compare_motion_pages=True, sticky_motion_pages=active)

    def test_compact_marker_delta_is_a_separate_explicit_trial(self):
        settings = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True)
        full_range = driver.mmo_capacity_args(MODE, **settings)
        delta = driver.mmo_capacity_args(MODE, sticky_motion_marker_delta=True, **settings)
        self.assertEqual([flag for flag in delta if flag != DELTA], full_range)
        report = {'compare_motion_pages': True, 'sticky_motion_pages': True, 'sticky_motion_marker_delta': True}
        verify.check_cross_10k_command(delta, {}, report, True, compare_motion_pages=True,
                                       sticky_motion_pages=True, marker_delta=True)
        with self.assertRaisesRegex(ValueError, 'marker-delta mode'):
            verify.check_cross_10k_command(delta, {}, report, True, compare_motion_pages=True,
                                           sticky_motion_pages=True)
        with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
            verify.check_cross_10k_command(full_range, {}, report, True, compare_motion_pages=True,
                                           sticky_motion_pages=True, marker_delta=True)

    def test_compact_velocity_ack_uses_the_same_fixed_offer(self):
        settings = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                        sticky_motion_marker_delta=True)
        control = driver.mmo_capacity_args(MODE, **settings)
        treatment = driver.mmo_capacity_args(MODE, durable_motion_ack_velocity=True, **settings)
        option = '--durable-motion-ack-velocity'
        self.assertEqual([arg for arg in treatment if arg != option], control)
        report = {'compare_motion_pages': True, 'sticky_motion_pages': True,
                  'sticky_motion_marker_delta': True, 'durable_motion_ack_velocity': True}
        verify.check_cross_10k_command(treatment, {}, report, True, compare_motion_pages=True,
                                       sticky_motion_pages=True, marker_delta=True)
        with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
            verify.check_cross_10k_command(control, {}, report, True, compare_motion_pages=True,
                                           sticky_motion_pages=True, marker_delta=True)

    def test_setup_budget_changes_only_the_bot_process_timeout(self):
        default = driver.mmo_capacity_args(MODE, duration_seconds=600)
        longer = driver.mmo_capacity_args(MODE, duration_seconds=600, setup_budget_seconds=240)
        index = default.index('--timeout') + 1
        self.assertEqual(default[index], '720')
        self.assertEqual(longer, [*default[:index], '840', *default[index+1:]])
        self.assertEqual(longer[longer.index('--duration') + 1], '600s')
        self.assertEqual(longer[longer.index('--round-interval') + 1], '5s')
        self.assertEqual(longer[longer.index('--min-worker-tick-hz') + 1], '18')
        verify.check_cross_10k_command(longer, {}, {}, False, duration_seconds=600, setup_budget_seconds=240)
        with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
            verify.check_cross_10k_command(longer, {}, {}, False, duration_seconds=600)
        for value in (119, 601, True, 240.0):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, 'must be from'):
                driver.mmo_setup_budget_seconds(MODE, value)
        with self.assertRaisesRegex(ValueError, 'requires --mode durable-cross-10k'):
            driver.mmo_capacity_args('formal', setup_budget_seconds=240)

    def test_compact_base_hints_are_selected_and_verified_explicitly(self):
        settings = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                        sticky_motion_marker_delta=True)
        normal = driver.mmo_capacity_args(MODE, **settings)
        hinted = driver.mmo_capacity_args(MODE, sticky_motion_base_hints=True, **settings)
        self.assertEqual(hinted, [*normal, '--sticky-motion-base-hints'])
        report = dict(compare_motion_pages=True, sticky_motion_pages=True, sticky_motion_marker_delta=True,
                      sticky_motion_base_hints=True)
        verify.check_cross_10k_command(hinted, {}, report, True, compare_motion_pages=True, sticky_motion_pages=True,
                                       marker_delta=True, base_hints=True)
        with self.assertRaisesRegex(ValueError, 'compact base hint mode'):
            verify.check_cross_10k_command(hinted, {}, report, True, compare_motion_pages=True, sticky_motion_pages=True,
                                           marker_delta=True)
        with self.assertRaisesRegex(ValueError, 'requires --sticky-motion-pages'):
            driver.mmo_capacity_args(MODE, sticky_motion_base_hints=True, durable_sticky_ownership=True)
        suffix = "dwe_world_work_tick_compact_base_hint_total"
        lines = ['dwe_world_ticks_total 5', 'dwe_world_tick_failures_total 0',
                 f'{suffix}{{kind="attempted_reads"}} 80', f'{suffix}{{kind="fallback_reads"}} 1',
                 f'{suffix}{{kind="reused_rows"}} 1005']
        samples = [_worker_metrics(('\n'.join(lines[:2]) + '\n').encode()), _worker_metrics('\n'.join(lines).encode())]
        result = verify.optional_motion_samples(samples, 'node-0', 'work_tick_compact_base_hints',
                                               ('attempted_reads', 'fallback_reads', 'reused_rows'))
        self.assertEqual(result, {'attempted_reads': 80, 'fallback_reads': 1, 'reused_rows': 1005})

    def test_compact_read_treatments_are_independently_selected_and_verified(self):
        settings = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                        sticky_motion_marker_delta=True, sticky_motion_base_hints=True)
        baseline = driver.mmo_capacity_args(MODE, **settings)
        report = {k: v for k, v in settings.items() if k != 'durable_sticky_ownership'}
        for policy, verifier_option in (('sticky_motion_compact_read_fusion', 'compact_fusion'),
                                        ('sticky_motion_prelock_read', 'prelock_read')):
            with self.subTest(policy=policy):
                treatment = driver.mmo_capacity_args(MODE, **settings, **{policy: True})
                self.assertEqual(treatment, [*baseline, '--' + policy.replace('_', '-')])
                kwargs = dict(compare_motion_pages=True, sticky_motion_pages=True, marker_delta=True,
                              base_hints=True, **{verifier_option: True})
                actual = {**report, policy: True}
                verify.check_cross_10k_command(treatment, {}, actual, True, **kwargs)
                with self.assertRaisesRegex(ValueError, 'compact'):
                    verify.check_cross_10k_command(treatment, {}, {**actual, policy: 1}, True, **kwargs)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_cross_10k_command(baseline, {}, actual, True, **kwargs)
        with self.assertRaisesRegex(ValueError, 'requires --sticky-motion-base-hints'):
            driver.mmo_capacity_args(MODE, sticky_motion_compact_read_fusion=True,
                                     **{**settings, 'sticky_motion_base_hints': False})
        with self.assertRaisesRegex(ValueError, 'requires --sticky-motion-pages'):
            driver.mmo_capacity_args(MODE, durable_sticky_ownership=True, sticky_motion_prelock_read=True)

    def test_page_guards_change_only_the_requested_policy(self):
        settings = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                        sticky_motion_marker_delta=True)
        for base_hints in (False, True):
            with self.subTest(base_hints=base_hints):
                baseline = driver.mmo_capacity_args(MODE, sticky_motion_base_hints=base_hints, **settings)
                treatment = driver.mmo_capacity_args(MODE, sticky_motion_base_hints=base_hints,
                                                     sticky_motion_page_guards=True, **settings)
                self.assertEqual(treatment, [*baseline, PAGE_GUARDS])
                config_args = Namespace(world_size=4096, chunk_size=16, tick_hz=20, sticky_motion_page_guards=True,
                                        sticky_motion_base_hints=base_hints, **settings)
                config = capacity.mesh_config(8, 'mmo', config_args)
                self.assertIs(config['sticky_motion_page_guards'], True)
                self.assertNotIn('sticky_motion_page_guards', capacity.mesh_config(8, 'slg', config_args))
                report = {**capacity.motion_page_report(config_args, config), 'sticky_motion_marker_delta': True}
                options = dict(compare_motion_pages=True, sticky_motion_pages=True, marker_delta=True,
                               base_hints=base_hints, page_guards=True)
                verify.check_cross_10k_command(treatment, {}, report, True, **options)
                for value in (False, 1):
                    with self.assertRaisesRegex(ValueError, 'page guard mode differs'):
                        verify.check_cross_10k_command(treatment, {}, {**report, 'sticky_motion_page_guards': value},
                                                       True, **options)
                for altered in (baseline, [*treatment, PAGE_GUARDS]):
                    with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                        verify.check_cross_10k_command(altered, {}, report, True, **options)

    def test_page_wire_v2_changes_only_guarded_mmo_offer_and_requires_exact_evidence(self):
        field = 'sticky_motion_page_wire_v2'
        flag = '--sticky-motion-page-wire-v2'
        settings = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                        sticky_motion_marker_delta=True, sticky_motion_page_guards=True)
        options = dict(compare_motion_pages=True, sticky_motion_pages=True, marker_delta=True, page_guards=True)
        args = Namespace(world_size=4096, chunk_size=16, tick_hz=20, **settings)
        baseline = driver.mmo_capacity_args(MODE, **settings)
        settings_v1 = capacity.mesh_config(8, 'mmo', args)
        report_v1 = {**capacity.motion_page_report(args, settings_v1), 'sticky_motion_marker_delta': True}
        self.assertNotIn(field, settings_v1)
        self.assertNotIn(field, report_v1)
        verify.check_cross_10k_command(baseline, {}, report_v1, True, **options)

        setattr(args, field, True)
        settings_v2 = capacity.mesh_config(8, 'mmo', args)
        report_v2 = {**capacity.motion_page_report(args, settings_v2), 'sticky_motion_marker_delta': True}
        self.assertIs(settings_v2[field], True)
        self.assertEqual(report_v2, {**report_v1, field: True})
        self.assertNotIn(field, capacity.mesh_config(8, 'slg', args))
        offer = driver.mmo_capacity_args(MODE, **settings, **{field: True})
        self.assertEqual(offer, [*baseline, flag])
        selected = dict(options, page_wire_v2=True)
        verify.check_cross_10k_command(offer, {}, report_v2, True, **selected)
        for invalid in (baseline, [*offer, flag]):
            with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                verify.check_cross_10k_command(invalid, {}, report_v2, True, **selected)
        for invalid in (report_v1, {**report_v2, field: 1}, {**report_v2, field: False}):
            with self.assertRaisesRegex(ValueError, 'wire v2 differs'):
                verify.check_cross_10k_command(offer, {}, invalid, True, **selected)
        with self.assertRaisesRegex(ValueError, 'wire v2 differs'):
            verify.check_cross_10k_command(baseline, {}, report_v2, True, **options)

        no_guards = {**settings, field: True, 'sticky_motion_page_guards': False}
        with self.assertRaisesRegex(ValueError, flag + ' requires ' + PAGE_GUARDS):
            driver.mmo_capacity_args(MODE, **no_guards)
        with self.assertRaisesRegex(ValueError, flag + ' requires ' + PAGE_GUARDS):
            capacity.validate_motion_page_arguments(Namespace(**no_guards))
        with self.assertRaisesRegex(ValueError, COMPARE_PAGES + ' requires --mode ' + MODE):
            driver.mmo_capacity_args('formal', **settings, **{field: True})
        with self.assertRaisesRegex(ValueError, COMPARE_PAGES + ' requires .*' + FLAG):
            driver.mmo_capacity_args(MODE, **{**settings, 'durable_sticky_ownership': False, field: True})

    def test_in_tick_policies_match_configuration_and_recorded_argv(self):
        shared = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                      sticky_motion_marker_delta=True, sticky_motion_page_guards=True)
        for guard_reuse, tick_velocity in ((True, False), (False, True), (True, True)):
            with self.subTest(guard_reuse=guard_reuse, tick_velocity=tick_velocity):
                baseline = driver.mmo_capacity_args(MODE, sticky_motion_base_hints=guard_reuse, **shared)
                policies = {'sticky_motion_guard_reuse': guard_reuse, 'sticky_motion_tick_velocity': tick_velocity}
                config_args = Namespace(world_size=4096, chunk_size=16, tick_hz=20,
                                        sticky_motion_base_hints=guard_reuse, **shared, **policies)
                config = capacity.mesh_config(8, 'mmo', config_args)
                slg = capacity.mesh_config(8, 'slg', config_args)
                report = {**capacity.motion_page_report(config_args, config), 'sticky_motion_marker_delta': True}
                selected = {name: enabled for name, enabled in policies.items() if enabled}
                flags = ['--' + name.replace('_', '-') for name in selected]
                for name, enabled in policies.items():
                    self.assertIs(config.get(name, False), enabled)
                    self.assertNotIn(name, slg)
                offer = driver.mmo_capacity_args(MODE, sticky_motion_base_hints=guard_reuse, **shared, **policies)
                self.assertEqual(offer, [*baseline, *flags])
                expected = dict(compare_motion_pages=True, sticky_motion_pages=True, marker_delta=True,
                                base_hints=guard_reuse, page_guards=True, guard_reuse=guard_reuse,
                                tick_velocity=tick_velocity)
                verify.check_cross_10k_command(offer, {}, report, True, **expected)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_cross_10k_command(baseline, {}, report, True, **expected)
                for name, enabled in policies.items():
                    for tampered in (not enabled, int(enabled)):
                        with self.assertRaisesRegex(ValueError, 'differs from the verified offer'):
                            verify.check_cross_10k_command(offer, {}, {**report, name: tampered}, True, **expected)
        for policy, flags, error in (
            ('sticky_motion_guard_reuse', {}, '--sticky-motion-base-hints'),
            ('sticky_motion_guard_reuse', {'sticky_motion_base_hints': True, 'sticky_motion_page_guards': False},
             '--sticky-motion-page-guards'),
            ('sticky_motion_tick_velocity', {'sticky_motion_page_guards': False}, '--sticky-motion-page-guards'),
        ):
            with self.subTest(policy=policy, flags=flags), self.assertRaisesRegex(ValueError, 'requires .*' + error):
                driver.mmo_capacity_args(MODE, **{**shared, **flags, policy: True})

    def test_guard_reuse_rebase_requires_guard_reuse_and_tick_velocity(self):
        field = 'sticky_motion_guard_reuse_rebase'
        flag = '--sticky-motion-guard-reuse-rebase'
        shared = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                      sticky_motion_marker_delta=True, sticky_motion_page_guards=True, sticky_motion_base_hints=True,
                      sticky_motion_guard_reuse=True, sticky_motion_tick_velocity=True)
        options = dict(compare_motion_pages=True, sticky_motion_pages=True, marker_delta=True, page_guards=True,
                       base_hints=True, guard_reuse=True, tick_velocity=True)
        baseline = driver.mmo_capacity_args(MODE, **shared)
        args = Namespace(world_size=4096, chunk_size=16, tick_hz=20, **shared)
        config = capacity.mesh_config(8, 'mmo', args)
        report = {**capacity.motion_page_report(args, config), 'sticky_motion_marker_delta': True}
        self.assertNotIn(field, config)
        self.assertNotIn(field, report)
        self.assertNotIn(flag, baseline)
        verify.check_cross_10k_command(baseline, {}, report, True, **options)

        setattr(args, field, True)
        config = capacity.mesh_config(8, 'mmo', args)
        report = {**capacity.motion_page_report(args, config), 'sticky_motion_marker_delta': True}
        self.assertIs(config[field], True)
        self.assertIs(report[field], True)
        self.assertNotIn(field, capacity.mesh_config(8, 'slg', args))
        offer = driver.mmo_capacity_args(MODE, **shared, **{field: True})
        expected_argv = baseline.copy()
        expected_argv.insert(expected_argv.index('--sticky-motion-guard-reuse') + 1, flag)
        self.assertEqual(offer, expected_argv)
        enabled = dict(options, guard_reuse_rebase=True)
        verify.check_cross_10k_command(offer, {}, report, True, **enabled)
        with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
            verify.check_cross_10k_command(baseline, {}, report, True, **enabled)
        for altered in ({k: v for k, v in report.items() if k != field}, {**report, field: 1}):
            with self.assertRaisesRegex(ValueError, 'guard rebase differs'):
                verify.check_cross_10k_command(offer, {}, altered, True, **enabled)
        for required in ('sticky_motion_guard_reuse', 'sticky_motion_tick_velocity'):
            invalid = {**shared, required: False, field: True}
            with self.subTest(required=required):
                with self.assertRaisesRegex(ValueError, flag + ' requires'):
                    driver.mmo_capacity_args(MODE, **invalid)
                with self.assertRaisesRegex(ValueError, flag + ' requires'):
                    capacity.validate_motion_page_arguments(Namespace(**invalid))

    def test_guarded_route_hint_requires_page_guards_and_composes_with_cache_and_tick(self):
        field = 'sticky_motion_guarded_route_hint'
        flag = '--sticky-motion-guarded-route-hint'
        shared = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                      sticky_motion_marker_delta=True, sticky_motion_page_guards=True,
                      sticky_motion_base_hints=True, sticky_motion_guard_reuse=True)
        for tick_velocity in (False, True):
            with self.subTest(tick_velocity=tick_velocity):
                policies = dict(shared, sticky_motion_tick_velocity=tick_velocity)
                baseline = driver.mmo_capacity_args(MODE, **policies)
                offer = driver.mmo_capacity_args(MODE, **policies, **{field: True})
                self.assertEqual(offer, [*baseline, flag])
                self.assertEqual('--sticky-motion-tick-velocity' in offer, tick_velocity)
                args = Namespace(world_size=4096, chunk_size=16, tick_hz=20, **policies, **{field: True})
                config = capacity.mesh_config(8, 'mmo', args)
                self.assertIs(config[field], True)
                self.assertIs(config.get('sticky_motion_tick_velocity', False), tick_velocity)
                self.assertNotIn(field, capacity.mesh_config(8, 'slg', args))
                report = {**capacity.motion_page_report(args, config), 'sticky_motion_marker_delta': True}
                self.assertIs(report[field], True)
                options = dict(compare_motion_pages=True, sticky_motion_pages=True, marker_delta=True, page_guards=True,
                               base_hints=True, guard_reuse=True, tick_velocity=tick_velocity, guarded_route_hint=True)
                verify.check_cross_10k_command(offer, {}, report, True, **options)
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_cross_10k_command(baseline, {}, report, True, **options)
                for altered in ({k: v for k, v in report.items() if k != field}, {**report, field: 1}):
                    with self.assertRaisesRegex(ValueError, 'route hint differs'):
                        verify.check_cross_10k_command(offer, {}, altered, True, **options)
        unguarded = {**shared, 'sticky_motion_page_guards': False, 'sticky_motion_guard_reuse': False, field: True}
        with self.assertRaisesRegex(ValueError, flag + ' requires --sticky-motion-page-guards'):
            driver.mmo_capacity_args(MODE, **unguarded)
        with self.assertRaisesRegex(ValueError, flag + ' requires --sticky-motion-page-guards'):
            capacity.validate_motion_page_arguments(Namespace(**unguarded))
        with self.assertRaisesRegex(ValueError, 'requires .*' + FLAG):
            driver.mmo_capacity_args(MODE, **{**shared, 'durable_sticky_ownership': False, field: True})

    def test_tick_velocity_max_wait_verifies_millisecond_offer_and_nanosecond_report(self):
        field = 'sticky_motion_tick_velocity_max_wait'
        argument = field + '_ms'
        flag = '--sticky-motion-tick-velocity-max-wait-ms'
        shared = dict(durable_sticky_ownership=True, compare_motion_pages=True, sticky_motion_pages=True,
                      sticky_motion_marker_delta=True, sticky_motion_page_guards=True, sticky_motion_tick_velocity=True)
        options = dict(compare_motion_pages=True, sticky_motion_pages=True, marker_delta=True, page_guards=True,
                       tick_velocity=True)
        baseline = driver.mmo_capacity_args(MODE, **shared)
        args = Namespace(world_size=4096, chunk_size=16, tick_hz=20, **shared)
        config = capacity.mesh_config(8, 'mmo', args)
        report = {**capacity.motion_page_report(args, config), 'sticky_motion_marker_delta': True}
        self.assertNotIn(field, config)
        self.assertNotIn(field, report)
        self.assertNotIn(flag, baseline)
        verify.check_cross_10k_command(baseline, {}, report, True, **options)
        with self.assertRaisesRegex(ValueError, 'max wait differs'):
            verify.check_cross_10k_command(baseline, {}, {**report, field: 0}, True, **options)

        for milliseconds, nanoseconds in ((1, 1_000_000), (27, 27_000_000), (50, 50_000_000)):
            with self.subTest(milliseconds=milliseconds):
                setattr(args, argument, milliseconds)
                config = capacity.mesh_config(8, 'mmo', args)
                report = {**capacity.motion_page_report(args, config), 'sticky_motion_marker_delta': True}
                self.assertEqual(config[field], nanoseconds)
                self.assertEqual(report[field], nanoseconds)
                self.assertIs(type(report[field]), int)
                self.assertNotIn(field, capacity.mesh_config(8, 'slg', args))
                offer = driver.mmo_capacity_args(MODE, **shared, **{argument: milliseconds})
                self.assertEqual(offer, [*baseline, flag, str(milliseconds)])
                expected = dict(**options, tick_velocity_max_wait_ms=milliseconds)
                verify.check_cross_10k_command(offer, {}, report, True, **expected)
                for tampered in (baseline, [*offer[:-1], str(milliseconds + 1)]):
                    with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                        verify.check_cross_10k_command(tampered, {}, report, True, **expected)
                for tampered in ({k: v for k, v in report.items() if k != field}, {**report, field: milliseconds},
                                 {**report, field: True}, {**report, field: Decimal(nanoseconds)}):
                    with self.assertRaisesRegex(ValueError, 'max wait differs'):
                        verify.check_cross_10k_command(offer, {}, tampered, True, **expected)

        for invalid in (-1, 51, True, 1.0):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, 'integer from 1 to 50'):
                    driver.mmo_capacity_args(MODE, **shared, **{argument: invalid})
                with self.assertRaisesRegex(ValueError, 'integer from 1 to 50'):
                    capacity.validate_motion_page_arguments(Namespace(**shared, **{argument: invalid}))
        missing_tick = {**shared, 'sticky_motion_tick_velocity': False, argument: 1}
        with self.assertRaisesRegex(ValueError, flag + ' requires --sticky-motion-tick-velocity'):
            driver.mmo_capacity_args(MODE, **missing_tick)
        with self.assertRaisesRegex(ValueError, flag + ' requires --sticky-motion-tick-velocity'):
            capacity.validate_motion_page_arguments(Namespace(**missing_tick))

    def test_in_tick_convergence_requires_real_use_and_explains_base_hint_evidence(self):
        reuse = {'attempted_reads': 12, 'reused_rows': 314, 'miss_rows': 8, 'full_samples': 9}
        velocity = {'queued': 5, 'committed': 3, 'fallback': 1, 'unknown': 1}
        active = {'compact_guard_reuse': reuse, 'motion_tick_velocity': velocity}
        idle = {'compact_guard_reuse': dict.fromkeys(reuse, 0), 'motion_tick_velocity': dict.fromkeys(velocity, 0)}
        options = {'base_hints': True, 'guard_reuse': True, 'tick_velocity': True}
        stats = {'node-0': active, 'node-1': idle}
        expected = {'sticky_motion_base_hints': True, 'sticky_motion_guard_reuse': True,
                    'sticky_motion_tick_velocity': True}
        self.assertEqual(verify.check_motion_convergence_evidence(stats, **options),
                         {**expected, 'compact_base_hint_evidence': 'guarded_full_sample'})
        for metric, field, option in (('compact_guard_reuse', 'full_samples', 'guard_reuse'),
                                      ('motion_tick_velocity', 'committed', 'tick_velocity')):
            with self.subTest(metric=metric):
                empty = {'node-0': {**active, metric: {**active[metric], field: 0}}, 'node-1': idle}
                with self.assertRaisesRegex(ValueError, 'do not corroborate'):
                    verify.check_motion_convergence_evidence(empty, **options)
                with self.assertRaisesRegex(ValueError, 'do not corroborate'):
                    missing = {'node-0': active, 'node-1': {k: v for k, v in idle.items() if k != metric}}
                    verify.check_motion_convergence_evidence(missing, **options)
                with self.assertRaisesRegex(ValueError, 'do not corroborate'):
                    verify.check_motion_convergence_evidence(stats, **{**options, option: False})
        active['compact_base_hints'] = {'attempted_reads': 4, 'fallback_reads': 1, 'reused_rows': 7}
        self.assertEqual(verify.check_motion_convergence_evidence(stats, **options), expected)
        active['compact_base_hints']['reused_rows'] = 0
        with self.assertRaisesRegex(ValueError, 'selected compact base hint policy'):
            verify.check_motion_convergence_evidence(stats, **options)
        with self.assertRaisesRegex(ValueError, 'selected compact base hint policy'):
            verify.check_motion_convergence_evidence({'node-0': {}}, base_hints=True)

    def test_guard_rebase_evidence_required_only_when_selected(self):
        reuse = dict.fromkeys(verify.COMPACT_GUARD_REUSE_KINDS, 2)
        velocity = dict.fromkeys(verify.MOTION_TICK_VELOCITY_OUTCOMES, 1)
        options = {'base_hints': True, 'guard_reuse': True, 'tick_velocity': True}
        metric = 'compact_guard_rebase'
        field = 'sticky_motion_guard_reuse_rebase'
        base = {'compact_guard_reuse': reuse, 'motion_tick_velocity': velocity}
        stats = {'node-0': base, 'node-1': base}
        self.assertNotIn(field, verify.check_motion_convergence_evidence(stats, **options))

        enabled = dict(options, guard_reuse_rebase=True)
        active = {**base, metric: {'rebased_rows': 7}}
        idle = {**base, metric: {'rebased_rows': 0}}
        self.assertIs(verify.check_motion_convergence_evidence({'node-0': active, 'node-1': idle}, **enabled)[field],
                      True)
        for insufficient in (stats, {'node-0': active, 'node-1': base}, {'node-0': idle, 'node-1': idle}):
            with self.assertRaisesRegex(ValueError, field):
                verify.check_motion_convergence_evidence(insufficient, **enabled)
        with self.assertRaisesRegex(ValueError, field):
            verify.check_motion_convergence_evidence({'node-0': active, 'node-1': idle}, **options)

    def test_tick_velocity_wait_fallback_is_optional_worker_telemetry(self):
        ticks = b'dwe_world_ticks_total 99\ndwe_world_tick_failures_total 1\n'
        metric = b'dwe_world_motion_tick_velocity_wait_fallback_total '
        self.assertNotIn('motion_tick_velocity_wait', _worker_metrics(ticks))
        for raw, expected in ((b'0', 0), (b'19', 19), (b'-1', None), (b'1.5', None)):
            with self.subTest(raw=raw):
                sample = _worker_metrics(ticks + metric + raw)
                self.assertEqual(sample['motion_tick_velocity_wait'], {'fallback': expected})
                self.assertNotIn('motion_tick_velocity', sample)

    def test_compact_read_treatment_counters(self):
        tick = ['dwe_world_ticks_total 99', 'dwe_world_tick_failures_total 1']
        phases = ('read', 'adopted', 'fallback', 'hold')
        counts = ('attempted', 'used', 'fallback')

        def sample(step):
            base = 'dwe_world_sticky_motion_prelock_seconds'
            lines = [f'{base}_{part}{{phase="{phase}"}} {value + step}'
                     for phase, count in zip(phases, (11, 7, 4, 12))
                     for part, value in (('count', count), ('sum', 0.5))]
            fusion = 'dwe_world_work_tick_compact_read_fusion_total'
            lines.extend(f'{fusion}{{outcome="{outcome}"}} {value + step}'
                         for outcome, value in zip(counts, (11, 9, 2)))
            return _worker_metrics('\n'.join(tick + lines).encode())

        before, after = sample(0), sample(2)
        self.assertEqual(verify.optional_motion_samples([before, after], 'node-0', 'compact_read_fusion', counts),
                         dict.fromkeys(counts, 2))
        self.assertEqual(verify.compact_prelock_samples([before, after], 'node-0'), dict.fromkeys(phases, 2))
        with self.assertRaisesRegex(ValueError, 'reset'):
            verify.compact_prelock_samples([after, before], 'node-0')
        after['sticky_motion_prelock']['adopted'] = None
        with self.assertRaisesRegex(ValueError, 'invalid compact prelock'):
            verify.compact_prelock_samples([before, after], 'node-0')

    def test_motion_page_report_is_typed_and_required_in_both_arms(self):
        args = Namespace(world_size=64, chunk_size=16, tick_hz=20, compare_motion_pages=True)
        for wanted in (False, True):
            with self.subTest(wanted=wanted):
                args.sticky_motion_pages = wanted
                config = capacity.mesh_config(8, 'mmo', args)
                self.assertIs(config.get('sticky_motion_pages', False), wanted)
                self.assertNotIn('sticky_motion_pages', capacity.mesh_config(8, 'slg', args))
                report = capacity.motion_page_report(args, config)
                self.assertEqual(report, {'compare_motion_pages': True, 'sticky_motion_pages': wanted})
                verify.check_motion_page_report(report, True, wanted)
                for data in ({}, {'compare_motion_pages': 1}, {'compare_motion_pages': True},
                             {**report, 'sticky_motion_pages': int(wanted)},
                             {**report, 'sticky_motion_pages': not wanted},
                             {**report, 'durable_handoff_batch': True},
                             {**report, 'durable_motion_ack_velocity': 1},
                             *([{**report, 'durable_motion_ack_velocity': True}] if not wanted else [])):
                    with self.assertRaisesRegex(ValueError, 'motion page'):
                        verify.check_motion_page_report(data, True, wanted)
        self.assertNotIn('sticky_motion_pages', capacity.mesh_config(8, 'mmo', Namespace(
            world_size=64, chunk_size=16, tick_hz=20)))
        self.assertEqual(capacity.motion_page_report(Namespace(), {}), {})
        verify.check_motion_page_report({}, False, False)
        with self.assertRaisesRegex(ValueError, 'comparison mode'):
            verify.check_motion_page_report({'compare_motion_pages': True, 'sticky_motion_pages': False}, False, False)

    def test_motion_page_cli_rejects_invalid_comparison_before_any_setup(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / 'out'
            base = ['capacity', '--output', str(output)]
            fixture = ['driver', '--source', tmp, '--etcd', str(output), '--output', str(output), '--mode', MODE]
            replay = ['verify', tmp, str(output), 'A1', '--mode', MODE]
            capacity_args = driver.mmo_capacity_args(MODE, durable_sticky_ownership=True, compare_motion_pages=True)
            capacity_args[1] = str(output)
            cases = [
                (capacity.main, base + [FLAG, PAGES], PAGES + ' requires'),
                (capacity.main, base + [FLAG, COMPARE_PAGES], 'requires MMO, three etcd voters'),
                (capacity.main, ['capacity', *capacity_args, '--durable-target-commit'], 'incompatible with --durable-target-commit'),
                (capacity.main, ['capacity', *capacity_args, DELTA], 'incompatible with ' + DELTA),
                (driver.main, fixture + [FLAG, PAGES], PAGES + ' requires'),
                (driver.main, fixture + [COMPARE_PAGES], 'requires --mode durable-cross-10k and ' + FLAG),
                (driver.main, fixture + [FLAG, COMPARE_PAGES, '--durable-motion-ack-velocity'],
                 'incompatible with --durable-motion-ack-velocity'),
                (verify.main, replay + [FLAG, PAGES], PAGES + ' requires'),
                (verify.main, replay + [FLAG, COMPARE_PAGES, PREFETCH], 'incompatible with ' + PREFETCH),
            ]
            guard_requires = PAGE_GUARDS + ' requires'
            guard_incompatible = PAGE_GUARDS + ' is incompatible'
            incompatible_flags = [['--sticky-motion-prelock-read'],
                                  ['--sticky-motion-base-hints', '--sticky-motion-compact-read-fusion']]
            for entry, command in ((capacity.main, ['capacity', *capacity_args]),
                                   (driver.main, fixture + [FLAG, COMPARE_PAGES]),
                                   (verify.main, replay + [FLAG, COMPARE_PAGES])):
                wait_flag = '--sticky-motion-tick-velocity-max-wait-ms'
                cases.append((entry, command + [wait_flag, '0'], 'invalid choice'))
                cases.append((entry, command + [wait_flag, '51'], 'invalid choice'))
                cases.append((entry, command + [wait_flag, '10'], wait_flag + ' requires --sticky-motion-tick-velocity'))
                rebase = '--sticky-motion-guard-reuse-rebase'
                cases.append((entry, command + [rebase], rebase + ' requires'))
                wire_v2 = '--sticky-motion-page-wire-v2'
                cases.append((entry, command + [wire_v2], wire_v2 + ' requires ' + PAGE_GUARDS))
                cases.append((entry, command + [PAGE_GUARDS], guard_requires))
                cases.extend((entry, command + [PAGES, DELTA, PAGE_GUARDS, *conflicting], guard_incompatible)
                             for conflicting in incompatible_flags)
            for entry, command, detail in cases:
                with self.subTest(command=command):
                    with (patch('sys.argv', command), redirect_stderr(StringIO()) as stderr,
                          self.assertRaises(SystemExit) as raised):
                        entry()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn(detail, stderr.getvalue())
                    self.assertFalse(output.exists())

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

    def test_launch_changes_only_requested_policy_and_duration(self):
        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            arms, timeouts = [], []
            for sticky, duration in ((False, None), (True, None), (True, 600)):
                root = Path(tmp) / f"{sticky}-{duration}"
                root.mkdir()

                def docker_volume(command, **_):
                    return command[-1] if command[2] == "create" else "\n".join(command[3:])

                def docker_run(command, *, timeout, **_):
                    trial = root / "A1"
                    timeouts.append(timeout)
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
                                    durable_motion_ack_velocity=True, durable_sticky_ownership=sticky, mmo_duration=duration)
            self.assertEqual(arms[1], arms[0] + [FLAG])
            self.assertEqual(arms[0][arms[0].index("--duration") + 1], "120s")
            self.assertEqual(arms[0][arms[0].index("--round-interval") + 1], "5s")
            self.assertEqual(arms[0][arms[0].index("--movers") + 1], "1000")
            self.assertEqual(arms[0][arms[0].index("--min-worker-tick-hz") + 1], "18")
            self.assertEqual(arms[0][arms[0].index("--timeout") + 1], "240")
            soak = arms[1][:]
            soak[soak.index("--duration") + 1] = "600s"
            soak[soak.index("--timeout") + 1] = "720"
            self.assertEqual(arms[2], soak)
            self.assertEqual(timeouts, [320, 320, 800])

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

    def test_duration_requires_the_native_eight_worker_10k_offer(self):
        with TemporaryDirectory() as tmp:
            output = Path(tmp) / 'out'
            capture = ['driver', '--source', tmp, '--etcd', str(output), '--output', str(output)]
            replay = ['verify', tmp, str(output), 'A1']
            duration = '--mmo-duration-seconds'
            invalid = (
                (driver.main, capture + ['--mode', 'formal', duration, '600'], 'requires --mode'),
                (driver.main, capture + ['--mode', MODE, duration, '115'], 'multiple of 5'),
                (driver.main, capture + ['--mode', MODE, duration, '601'], 'multiple of 5'),
                (driver.main, capture + ['--mode', MODE, duration, '1805'], 'multiple of 5'),
                (verify.main, replay + [duration, '600'], 'requires --mode'),
                (verify.main, replay + ['--mode', MODE, duration, '600', '--fixture'], 'native WAL fixture'),
                (verify.main, replay + ['--mode', MODE, duration, '600', '--workers', '4'], 'native WAL fixture'),
                (verify.main, replay + ['--mode', MODE, duration, '605.5'], 'invalid int'),
            )
            for entry, args, message in invalid:
                with self.subTest(args=args):
                    with (patch('sys.argv', args), redirect_stderr(StringIO()) as stderr,
                          self.assertRaises(SystemExit) as raised):
                        entry()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn(message, stderr.getvalue())
                    self.assertFalse(output.exists())
            self.assertEqual(driver.mmo_capacity_args(MODE, duration_seconds=120), driver.mmo_capacity_args(MODE))

    def test_soak_manifest_binds_duration_and_limits(self):
        run = {'etcd_leader_read_preference': True}
        layout = {'auto_compaction': {'mode': 'periodic', 'retention_seconds': 60}, 'quota_backend_bytes': 6 << 30}
        command = driver.mmo_capacity_args(MODE, retention_seconds=60, quota_backend_bytes=6 << 30,
                                           duration_seconds=600, **run)
        verify.check_cross_10k_command(command, layout, run, False, duration_seconds=600)
        with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
            verify.check_cross_10k_command(command, layout, run, False)
        for flag, forged in (('--duration', '595s'), ('--timeout', '240'),
                             ('--min-worker-tick-hz', '0'), ('--etcd-retention-seconds', '30')):
            changed = command[:]
            changed[changed.index(flag) + 1] = forged
            with self.subTest(flag=flag):
                with self.assertRaisesRegex(ValueError, 'recorded process arguments'):
                    verify.check_cross_10k_command(changed, layout, run, False, duration_seconds=600)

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
        run, schedule = standard_mmo_report(120)
        work = verify.check_workload(run, schedule, 8)
        verify.check_cross_10k_workload(run, work, schedule)
        with self.assertRaisesRegex(ValueError, 'differs from the exact 10k'):
            verify.check_cross_10k_workload(run, {**work, 'rounds_completed': 23}, schedule)
        incomplete = deepcopy(work)
        incomplete['operations']['observe']['attempts'] -= 1
        with self.assertRaisesRegex(ValueError, 'input or observation operations'):
            verify.check_cross_10k_workload(run, incomplete, schedule)

    def test_soak_rejects_self_consistent_shorter_offer_or_elapsed_window(self):
        full, schedule = standard_mmo_report(600)
        full_work = verify.check_workload(full, schedule, 8)
        verify.check_cross_10k_workload(full, full_work, schedule, duration_seconds=600)
        self.assertEqual(full_work['rounds_completed'], 120)
        self.assertEqual(full_work['operations']['input']['attempts'], 120_000)
        shorter, shorter_schedule = standard_mmo_report(120)
        short_work = verify.check_workload(shorter, shorter_schedule, 8)
        with self.assertRaisesRegex(ValueError, 'differs from the exact 10k'):
            verify.check_cross_10k_workload(shorter, short_work, shorter_schedule, duration_seconds=600)
        with self.assertRaisesRegex(ValueError, 'differs from the exact 10k'):
            verify.check_cross_10k_workload(full, {**full_work, 'duration_ns': 120 * verify.NS}, schedule,
                                           duration_seconds=600)
        partial = deepcopy(full_work)
        partial['operations']['observation_frame']['attempts'] -= 1
        with self.assertRaisesRegex(ValueError, 'input or observation operations'):
            verify.check_cross_10k_workload(full, partial, schedule, duration_seconds=600)

    def test_soak_rejects_forged_wall_window_and_disabled_gate(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            capacity = root / 'A1/capacity/mmo-8'
            capacity.mkdir(parents=True)
            build = {'commit': 'a' * 40}
            run, schedule = standard_mmo_report(600)
            start = 1_000 * verify.NS
            run.update(git_commit=build['commit'], git_modified=False, os='linux', workload_started_unix_ns=start,
                       workload_ended_unix_ns=start + 120 * verify.NS)
            report = capacity / 'report.json'
            report.write_text(json.dumps(run))
            (capacity / 'bot-schedule.json').write_text(json.dumps(schedule))
            with self.assertRaisesRegex(ValueError, 'wall window disagrees with duration'):
                verify.read_trial(root, 'A1', build, False, 8, cross_10k=True, mmo_duration=600)

            end = start + 600 * verify.NS
            run['workload_ended_unix_ns'] = end
            report.write_text(json.dumps(run))
            cadence = dict(workload_started_unix_ns=start, workload_ended_unix_ns=end, workload_ns=end - start,
                           sample_interval_ms=250, gate={'min_coverage': 0.8, 'min_success_hz': 0, 'failures': []})
            (capacity / 'worker-cadence.json').write_text(json.dumps(cadence))
            (root / 'A1/capacity.exit').write_text('0\n')
            with patch.object(verify, 'worker_samples', return_value={
                'node-0': {'coverage': Decimal('0.99'), 'success_hz': Decimal(20)},
            }):
                with self.assertRaisesRegex(ValueError, 'gate changed'):
                    verify.read_trial(root, 'A1', build, False, 8, cross_10k=True, mmo_duration=600)

            cadence['gate']['min_success_hz'] = 18
            (capacity / 'worker-cadence.json').write_text(json.dumps(cadence))
            with patch.object(verify, 'worker_samples', return_value={
                'node-0': {'coverage': Decimal('0.2'), 'success_hz': Decimal(20)},
            }):
                with self.assertRaisesRegex(ValueError, 'evidence is incomplete'):
                    verify.read_trial(root, 'A1', build, False, 8, cross_10k=True, mmo_duration=600)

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
            self.assertNotIn('motion_page_guard_batches', stats['node-0'])

            for sample, outcomes in zip(samples, ((1, 1, 0), (12, 10, 2), (90, 80, 10)), strict=True):
                lines = ['dwe_world_ticks_total 20', 'dwe_world_tick_failures_total 0']
                lines.extend(f'dwe_world_motion_page_guard_batches_total{{outcome="{outcome}"}} {n}'
                             for outcome, n in zip(('attempted', 'applied', 'fallback'), outcomes, strict=True))
                sample['motion_page_guard_batches'] = _worker_metrics('\n'.join(lines).encode())['motion_page_guard_batches']
            write_samples()
            stats = verify.worker_samples(capacity, 1, verify.NS + 2, cadence, 1, verify_handoffs=True)
            self.assertEqual(stats['node-0']['motion_page_guard_batches'], {'attempted': 11, 'applied': 9, 'fallback': 2})
            samples[1]['motion_page_guard_batches']['applied'] = 0
            write_samples()
            with self.assertRaisesRegex(ValueError, 'motion_page_guard_batches applied reset'):
                verify.worker_samples(capacity, 1, verify.NS + 2, cadence, 1, verify_handoffs=True)
            samples[0].pop('motion_page_guard_batches')
            write_samples()
            with self.assertRaisesRegex(ValueError, 'missing initial motion_page_guard_batches counters'):
                verify.worker_samples(capacity, 1, verify.NS + 2, cadence, 1, verify_handoffs=True)
            samples[1].pop('scalar_handoffs')
            write_samples()
            with self.assertRaisesRegex(ValueError, 'missing or invalid automatic handoff counter'):
                verify.worker_samples(capacity, 1, verify.NS + 2, cadence, 1, verify_handoffs=True)

    def test_convergence_counter_deltas_are_scraped_in_full(self):
        groups = (
            ('compact_guard_reuse', 'dwe_world_work_tick_compact_guard_reuse_total',
             'kind', verify.COMPACT_GUARD_REUSE_KINDS),
            ('motion_tick_velocity', 'dwe_world_motion_tick_velocity_total',
             'outcome', verify.MOTION_TICK_VELOCITY_OUTCOMES),
            ('compact_guard_rebase', 'dwe_world_work_tick_compact_guard_rebased_rows_total',
             None, ('rebased_rows',)),
        )
        with TemporaryDirectory() as tmp:
            capacity = Path(tmp)
            for when in ('before', 'after'):
                (capacity / f'worker-0-{when}.prom').write_text(
                    'dwe_world_worker_info{node="node-0",incarnation="same"} 1\n'
                    'dwe_world_handoffs_total 0\n')
            cadence = {'workers': {'node-0': {
                'status': 'measured', 'scrape_errors': 0, 'samples': 2, 'covered_ns': verify.NS,
                'attempts': 20, 'failures': 0, 'successes': 20, 'success_hz': Decimal(20),
            }}}

            def sample(at, attempts, total):
                lines = [f'dwe_world_ticks_total {attempts}', 'dwe_world_tick_failures_total 0',
                         'dwe_world_handoffs_total 0', f'dwe_world_motion_batch_rows_acknowledged_total {total}']
                for _, series, label, fields in groups:
                    for field in fields:
                        name = f'{series}{{{label}="{field}"}}' if label else series
                        lines.append(f'{name} {total}')
                return {'worker': 'node-0', 'started_unix_ns': at, 'ended_unix_ns': at + 1,
                        'started_monotonic_ns': at, 'ended_monotonic_ns': at + 1,
                        **_worker_metrics('\n'.join(lines).encode())}

            def collect(samples):
                (capacity / 'worker-ticks.jsonl').write_text(''.join(json.dumps(row) + '\n' for row in samples))
                return verify.worker_samples(capacity, 1, verify.NS + 2, cadence, 1, verify_handoffs=True)['node-0']

            before, after = sample(1, 0, 0), sample(verify.NS + 1, 20, 20)
            data = collect([before, after])
            for metric, _, _, fields in groups:
                self.assertEqual(data[metric], dict.fromkeys(fields, 20))
                with self.assertRaisesRegex(ValueError, f'missing initial {metric}'):
                    collect([{**before, metric: None}, after])
                with self.assertRaisesRegex(ValueError, f'invalid {metric}'):
                    collect([before, {**after, metric: {}}])
            without_rebase = [{k: v for k, v in row.items() if k != 'compact_guard_rebase'} for row in (before, after)]
            self.assertNotIn('compact_guard_rebase', collect(without_rebase))
            zero = {**after, **{metric: dict.fromkeys(fields, 0) for metric, _, _, fields in groups}}
            data = collect([before, zero])
            for metric, _, _, fields in groups:
                self.assertEqual(data[metric], dict.fromkeys(fields, 0))


class BtrfsNocowTests(unittest.TestCase):
    def test_flags_reject_other_trials_before_setup(self):
        with TemporaryDirectory() as tmp, redirect_stderr(StringIO()) as stderr:
            output = Path(tmp) / 'unused'
            for entry, args in (
                (driver.main, ['driver', '--source', tmp, '--output', str(output), '--etcd', tmp,
                               '--mode', 'formal', '--btrfs-nocow']),
                (verify.main, ['verify', tmp, str(output), 'B1', '--mode', MODE, '--btrfs-nocow']),
                (verify.main, ['verify', tmp, str(output), 'A1', '--mode', MODE, '--btrfs-nocow', '--fixture']),
            ):
                with self.subTest(args=args), patch('sys.argv', args):
                    stderr.seek(0)
                    stderr.truncate(0)
                    with self.assertRaises(SystemExit) as raised:
                        entry()
                    self.assertEqual(raised.exception.code, 2)
                    self.assertIn('--btrfs-nocow requires the single A1', stderr.getvalue())
            self.assertFalse(output.exists())

    def test_volume_types_attestation_and_entrypoint_must_match(self):
        with TemporaryDirectory() as tmp, redirect_stdout(StringIO()):
            root = Path(tmp)
            fixture = root / 'fixture'
            fixture.mkdir()
            (fixture / 'mounts.py').write_text(driver.MOUNTS)
            trial = root / 'A1'
            flags = {'root_flags': '--C---', 'child_flags': '--C---', 'file_flags': '--C---'}
            mounts = {'wal_mount': driver.WAL, 'backend_mount': driver.BACKEND, 'wal_fs': 'btrfs',
                      'backend_fs': 'btrfs', 'wal_bytes': 1,
                      'btrfs_nocow': {'wal': flags, 'backend': flags.copy()}}

            def docker_volume(command, **_):
                return command[-1] if command[2] == 'create' else '\n'.join(command[3:])

            def docker_run(command, **_):
                recorded = json.loads((trial / 'command.json').read_text())
                self.assertEqual(command, recorded)
                self.assertIn(driver.BTRFS_NOCOW_TREATMENT, recorded)
                (trial / 'storage-layout.json').write_text(json.dumps(mounts))
                target = trial / 'capacity/mmo-8/report.json'
                target.parent.mkdir(parents=True)
                target.write_text('{}')
                return driver.subprocess.CompletedProcess(command, 0)

            with (patch.object(driver, 'check', side_effect=docker_volume),
                  patch.object(driver.subprocess, 'run', side_effect=docker_run)):
                driver.run_case(fixture, root, 'A1', MODE, btrfs_nocow=True)
            layout, members = {'wal_root': driver.WAL}, {'members': {'one': {'data_dir': driver.BACKEND + '/voter/data'}}}
            build = {'images': {'python': driver.PYTHON}}
            verified, command = verify.check_mounts(trial, 'A1', layout, members, build, btrfs_nocow=True)
            self.assertEqual(verified, mounts)
            self.assertIn('--etcd-wal-root', command)
            with self.assertRaisesRegex(ValueError, 'unexpected NOCOW'):
                verify.check_mounts(trial, 'A1', layout, members, build)
            for malformed in ({**mounts, 'wal_fs': 'ext4'},
                              {**mounts, 'btrfs_nocow': {'wal': flags, 'backend': {**flags, 'file_flags': '------'}}},
                              {**mounts, 'btrfs_nocow': {'wal': flags}}):
                with self.subTest(malformed=malformed), self.assertRaisesRegex(ValueError, 'NOCOW'):
                    verify.check_nocow_mounts(malformed, True)
            (fixture / 'mounts.py').write_text('pass\n')
            with self.assertRaisesRegex(ValueError, 'mount initializer differs'):
                verify.check_mounts(trial, 'A1', layout, members, build, btrfs_nocow=True)
