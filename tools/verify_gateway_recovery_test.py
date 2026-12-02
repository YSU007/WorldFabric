import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from verify_gateway_recovery import verify_run


SECOND = 1_000_000_000
NONCE = '7' * 32
POSITION = {'X': 15.5, 'Y': -3.25}
MODES = ('loopback_smoke', 'operator_observed_endpoint_fault')


def artifacts(mode):
    names = ('gateway', 'source', 'successor')
    endpoints = dict(zip(names, ['http://127.0.0.1:9001', 'http://127.0.0.1:9002', 'http://127.0.0.1:9003'] if
                         mode == 'loopback_smoke' else [f'https://{name}.example' for name in names], strict=True))
    worker = {'source': 'west', 'successor': 'spare'}
    baseline = {'topology_version': 5, 'incarnation': 'primary-instance'}
    standby = {'topology_version': 5, 'incarnation': 'spare-instance'}
    ids = ['command:mmo:' + hashlib.sha256(f'input:17:{NONCE}-{name}'.encode()).hexdigest()
           for name in ('walk', 'hold', 'resumed')]

    def receipt(index, node, epoch, revision):
        return {'id': ids[index], 'found': True, 'outcome': 'applied', 'owner': node, 'epoch': epoch, 'revision': revision,
                'version': 4, 'view_version': 3}

    older = [receipt(0, 'west', 1, 11), receipt(1, 'west', 1, 12)]
    state = {'entity': 17, 'cell': 'west-cell', 'deleted': False, 'version': 4, 'view_version': 3,
             'position': POSITION.copy(), 'velocity': {'X': 0, 'Y': 0}}
    before = dict(state, node='west', epoch=1, record_revision=21, receipts=[*older, {'id': ids[2], 'found': False}])
    after = dict(state, node='spare', epoch=2, record_revision=24, receipts=[*older, receipt(2, 'spare', 2, 24)])

    def probe(phase, start, outcome, **details):
        return {'phase': phase, 'start_ns': start * SECOND, 'end_ns': (start + 1) * SECOND, 'outcome': outcome, **details}

    def view(phase, start, sequence, reliable=None, present=True):
        actor = {'entity': 17, 'version': 3, 'position': POSITION.copy()} if present else None
        return probe(phase, start, 'ok' if present else 'incomplete',
                     frame={'position_sequence': sequence, 'reliable': reliable, 'actor_update': actor})

    probes = [
        view('initial_view', 10, 1, {'sequence': 1, 'reset': True}),
        view('view_before_permit', 20, 2),
        view('view', 31, 3, present=False),
        probe('source_health', 40, 'http_503', code='unavailable'),
        probe('fresh_input', 42, 'transport_unavailable'),
        view('view', 55, 4, {'sequence': 2, 'reset': False}),
        probe('fresh_input', 58, 'ok'),
    ]
    marker = {'nonce': NONCE, 'source_endpoint': endpoints['source'], 'successor_endpoint': endpoints['successor'], **worker}
    recovered = {
        'evidence_version': 1, 'status': 'passed', 'mode': mode, 'world': 'test-world', 'space': 'map', 'cell': 'west-cell',
        'player': 17, 'endpoints': endpoints, **worker, 'source_before': baseline, 'successor_before': standby,
        'successor_after': {'topology_version': 6, 'incarnation': standby['incarnation']},
        'armed_source_rechecked': True, 'armed_standby_rechecked': True, 'gateway_scope': {'world': 'test-world', 'space': 'map'},
        'before': before, 'after': after, 'after_replay': after, 'original_input_replay_unchanged': True,
        'receipt_evidence': {'acknowledged_before': 2, 'retained': 2, 'lost': 0, 'changed': 0},
        'client_stream': {'ack': 2, 'position_sequence': 4},
        'allowed_client_recovery_ms': 30_000, 'recovery_timeout_ns': 30 * SECOND,
        'timeline': {
            'fault_permit_ns': 30 * SECOND, 'operator_applied_observed_ns': 39 * SECOND, 'last_healthy_view_ns': 21 * SECOND,
            'source_unavailable_ns': 41 * SECOND, 'source_probe_outcome': 'http_503', 'first_unavailable_view_ns': 32 * SECOND,
            'first_unavailable_input_ns': 43 * SECOND, 'first_recovered_view_ns': 56 * SECOND, 'first_recovered_input_ns': 59 * SECOND,
        },
        'timings': {'client_recovery_upper_bound_ns': 29 * SECOND, 'fresh_input_from_permit_ns': 29 * SECOND,
                    'fresh_view_from_permit_ns': 26 * SECOND, 'observed_view_gap_ns': 35 * SECOND},
    }
    permit = dict(marker, permit_monotonic_ns=30 * SECOND, source_state=baseline.copy(), successor_state=standby.copy())
    files = {'recovery.json': recovered, 'armed.json': dict(marker, player=17), 'fault-permit.json': permit,
             'fault-request': NONCE, 'fault-applied': NONCE, 'client-probes.jsonl': probes}
    # Deserialization gives each evidence object its own state.
    return json.loads(json.dumps(files))


def write(directory, files):
    for name, content in files.items():
        if name == 'client-probes.jsonl':
            rendered = ''.join(json.dumps(line) + '\n' for line in content)
        elif name.endswith('.json'):
            rendered = json.dumps(content) + '\n'
        else:
            rendered = content + '\n'
        (directory / name).write_text(rendered)


class GatewayOfflineRecoveryTests(unittest.TestCase):
    def test_verifies_both_scopes_and_hashes_the_exact_inputs(self):
        for mode in MODES:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                expected = artifacts(mode)
                write(directory, expected)
                result = verify_run(directory, world='test-world', space='map')
                self.assertEqual(result['status'], 'verified')
                self.assertEqual(result['mode'], mode)
                self.assertEqual(result['physical_host_verification'], 'external')
                self.assertEqual(result['session_busy_probes'], 0)
                for key in ('receipt_evidence', 'timings', 'client_stream'):
                    self.assertEqual(result[key], expected['recovery.json'][key])
                self.assertEqual(result['receipt_scope'], 'acknowledged_test_inputs')
                self.assertEqual(result['sha256'], {name: hashlib.sha256((directory / name).read_bytes()).hexdigest()
                                                   for name in expected})
                with self.assertRaisesRegex(ValueError, 'expected scope'):
                    verify_run(directory, world='wrong')

    def test_checks_busy_gateway_probes_without_counting_them_as_success(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            files = artifacts(MODES[0])
            probes = files['client-probes.jsonl']
            probes[2].pop('frame')
            for index in (2, 4):
                probes[index].update(outcome='http_429', code='session_busy')
            write(directory, files)
            verified = verify_run(directory)
            self.assertEqual(verified['session_busy_probes'], 2)
            self.assertEqual(verified['probe_counts']['view'], {'http_429': 1, 'ok': 1})
            self.assertEqual(verified['probe_counts']['fresh_input'], {'http_429': 1, 'ok': 1})
            self.assertEqual(verified['timings'], files['recovery.json']['timings'])
            files['recovery.json']['recovery_timeout_ns'] = 28 * SECOND
            write(directory, files)
            with self.assertRaisesRegex(ValueError, 'recorded recovery deadline'):
                verify_run(directory)

    def test_rejects_unqualified_busy_and_requires_recovery_after_it(self):
        for index, edits, issue in (
            (0, {'outcome': 'http_429', 'code': 'session_busy'}, 'pre-permit view'),
            (1, {'outcome': 'http_429', 'code': 'session_busy'}, 'pre-permit view'),
            (1, {'code': 'session_busy'}, 'invalid Gateway session_busy'),
            (3, {'outcome': 'http_429', 'code': 'session_busy'}, 'invalid Gateway session_busy'),
            (4, {'phase': 'command', 'outcome': 'http_429', 'code': 'session_busy'}, 'invalid Gateway session_busy'),
            (4, {'start_ns': 29 * SECOND, 'outcome': 'http_429', 'code': 'session_busy'}, 'probe timestamps'),
            (4, {'outcome': 'http_429'}, 'invalid post-permit probe'),
            (4, {'outcome': 'http_429', 'code': 'capacity'}, 'invalid post-permit probe'),
            (4, {'outcome': 'http_503', 'code': 'session_busy'}, 'invalid Gateway session_busy'),
            (6, {'outcome': 'http_429', 'code': 'session_busy'}, 'missing successful recovery'),
        ):
            with self.subTest(index=index, edits=edits), tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                files = artifacts(MODES[0])
                files['client-probes.jsonl'][index].update(edits)
                write(directory, files)
                with self.assertRaisesRegex(ValueError, issue):
                    verify_run(directory)

    def test_rejects_altered_frames(self):
        for label, edit, issue in (
            ('actor', lambda p: p[5]['frame']['actor_update'].update(entity=18), 'held canonical entity'),
            ('position', lambda p: p[5]['frame']['actor_update']['position'].update(X=11), 'held canonical entity'),
            ('view version', lambda p: p[5]['frame']['actor_update'].update(version=1), 'held canonical entity'),
            ('position sequence', lambda p: p[5]['frame'].update(position_sequence=1), 'position sequence'),
            ('reliable reset', lambda p: p[5]['frame']['reliable'].update(reset=True), 'reset an acknowledged session'),
            ('reliable sequence', lambda p: p[5]['frame']['reliable'].update(sequence=1), 'reliable sequence'),
            ('missing actor', lambda p: p[5]['frame'].update(actor_update=None), 'reported observation outcome'),
            ('first reliable missing', lambda p: p[0]['frame'].update(reliable=None), 'reported observation outcome'),
            ('frame missing', lambda p: p[2].pop('frame'), 'raw frame evidence'),
            ('frame attached to failed request', lambda p: p[3].update(frame=p[0]['frame']), 'raw frame evidence'),
            ('wrong frame phase', lambda p: p[6].update(frame=p[0]['frame']), 'raw frame evidence'),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                files = artifacts(MODES[0])
                edit(files['client-probes.jsonl'])
                write(directory, files)
                with self.assertRaisesRegex(ValueError, issue):
                    verify_run(directory)

    def test_rejects_altered_receipts_cutover_and_time(self):
        for label, edit, issue in (
            ('retained receipt', lambda r: r['after']['receipts'][0].update(revision=9), 'acknowledged pre-fault|original receipts'),
            ('execution ID', lambda r: r['after']['receipts'][2].update(id='command:other'), 'canonical actor'),
            ('fresh owner', lambda r: r['after']['receipts'][2].update(owner='west'), 'unproved applied receipt'),
            ('replay row changed', lambda r: r['after_replay'].update(record_revision=27), 'pre-fault replay'),
            ('receipt lost summary', lambda r: r['receipt_evidence'].update(lost=1), 'pre-fault replay'),
            ('lost type', lambda r: r['receipt_evidence'].update(lost=False), 'invalid acknowledged input'),
            ('reported upper bound', lambda r: r['timings'].update(client_recovery_upper_bound_ns=1), 'reconstructed monotonic'),
            ('source unavailable shifted', lambda r: r['timeline'].update(source_unavailable_ns=38 * SECOND), 'raw probes disagree'),
            ('fault ahead of permit', lambda r: r['timeline'].update(operator_applied_observed_ns=2 * SECOND), 'operator action chronology'),
            ('timeout', lambda r: r.update(recovery_timeout_ns=20 * SECOND), 'recorded recovery deadline'),
            ('explicit gate', lambda r: r.update(allowed_client_recovery_ms=20_000), 'configured recovery gate'),
            ('reported client stream', lambda r: r['client_stream'].update(ack=51), 'reported final client stream'),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                files = artifacts(MODES[0])
                edit(files['recovery.json'])
                write(directory, files)
                with self.assertRaisesRegex(ValueError, issue):
                    verify_run(directory)

    def test_rejects_wrong_nonce_and_standby_replacement(self):
        for label, edit, issue in (
            ('marker', lambda f: f.update({'fault-applied': '8' * 32}), 'fault marker'),
            ('permit nonce', lambda f: f['fault-permit.json'].update(nonce='8' * 32), 'different source, standby or nonce'),
            ('permit endpoint', lambda f: f['fault-permit.json'].update(successor_endpoint='https://other.example'),
             'different source, standby or nonce'),
            ('permit incarnation', lambda f: f['fault-permit.json']['successor_state'].update(incarnation='wrong'),
             'standby changed'),
            ('replacement standby', lambda f: f['recovery.json']['successor_after'].update(incarnation='restart'),
             'standby changed'),
            ('unverified standby', lambda f: f['recovery.json'].update(armed_standby_rechecked=False), 'standby changed'),
            ('prearm topology mismatch', lambda f: f['recovery.json']['successor_before'].update(topology_version=4),
             'standby changed'),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                files = artifacts(MODES[1])
                edit(files)
                write(directory, files)
                with self.assertRaisesRegex(ValueError, issue):
                    verify_run(directory)

    def test_cli_accepts_current_schema_and_fails_on_legacy_or_repeated_field(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            files = artifacts(MODES[0])
            script = Path(__file__).with_name('verify_gateway_recovery.py')
            command = [sys.executable, '-B', str(script), str(directory)]
            write(directory, files)
            successful = subprocess.run(command, capture_output=True, text=True, check=True)
            self.assertEqual(json.loads(successful.stdout)['status'], 'verified')
            files['recovery.json']['evidence_version'] = 0
            write(directory, files)
            failed = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(failed.returncode, 0)
            self.assertEqual(failed.stdout, '')
            self.assertIn('unsupported Gateway recovery evidence version', failed.stderr)
            path = directory / 'armed.json'
            path.write_text('{"nonce":"one","nonce":"two"}')
            repeated = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(repeated.returncode, 0)
            self.assertIn('repeated JSON field', repeated.stderr)
