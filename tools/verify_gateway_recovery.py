#!/usr/bin/env python3
"""Verify an operator or loopback Gateway recovery artifact without network access."""

import argparse
from collections import Counter, defaultdict
import hashlib
from ipaddress import ip_address
import json
import math
import os
from pathlib import Path
import re
import stat
from urllib.parse import urlsplit


STATE = ('entity', 'deleted', 'version', 'view_version', 'position', 'velocity')
ZERO = {'X': 0, 'Y': 0}
UNAVAILABLE = {'http_502', 'http_503', 'http_504', 'transport_unavailable'}
VIEW_PHASES = {'initial_view', 'view_before_permit', 'view'}
RECOVERY_MODES = {'loopback_smoke', 'operator_observed_endpoint_fault'}
EVIDENCE_LIMITS = {
    'recovery.json': 64 << 10,
    'armed.json': 8 << 10,
    'fault-permit.json': 8 << 10,
    'fault-request': 128,
    'fault-applied': 128,
    'client-probes.jsonl': 32 << 20,
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def positive(value):
    return type(value) is int and value > 0


def point(value):
    return (isinstance(value, dict) and value.keys() == ZERO.keys() and
            all(type(axis) in (float, int) and math.isfinite(axis) for axis in value.values()))


def verify_snapshots(recovery, nonce):
    before, after, replay = (recovery[k] for k in ('before', 'after', 'after_replay'))
    player = recovery['player']
    require(positive(player) and recovery['gateway_scope'] == {k: recovery[k] for k in ('world', 'space')} and
            recovery['armed_source_rechecked'] is True, 'missing original session scope or fault boundary check')
    ids = ['command:mmo:' + hashlib.sha256(f'input:{player}:{nonce}-{suffix}'.encode()).hexdigest()
           for suffix in ('walk', 'hold', 'resumed')]
    for row in (before, after, replay):
        require(positive(row['entity']) and row['entity'] == player and row['deleted'] is False and
                point(row['velocity']) and row['velocity'] == ZERO and point(row['position']) and row['cell'] == recovery['cell'] and
                all(positive(row[key]) for key in ('epoch', 'version', 'view_version', 'record_revision')) and
                [item['id'] for item in row['receipts']] == ids, 'canonical actor/incarnation audit does not match the armed entity')
    require(before['node'] == recovery['source'] and after['node'] == recovery['successor'] and
            after['epoch'] - before['epoch'] == 1 and after['record_revision'] > before['record_revision'] and
            tuple(before[key] for key in STATE) == tuple(after[key] for key in STATE), 'authority cutover changed held state or skipped an Epoch')
    original = before['receipts'][:2]
    require(original == after['receipts'][:2] and before['receipts'][2] == {'id': ids[2], 'found': False},
            'original receipts changed or the resumed input was already committed')
    for receipt, record in [(receipt, before) for receipt in original] + [(after['receipts'][2], after)]:
        require(receipt['found'] is True and receipt['outcome'] == 'applied' and receipt['owner'] == record['node'] and
                positive(receipt['epoch']) and receipt['epoch'] == record['epoch'] and positive(receipt['revision']) and receipt['revision'] <= record['record_revision'] and
                positive(receipt['version']) and receipt['version'] <= record['version'] and
                positive(receipt['view_version']) and receipt['view_version'] <= min(record['view_version'], receipt['version']),
                'unproved applied receipt')
    revisions = [old['revision'] for old in original] + [after['receipts'][2]['revision']]
    require(revisions[0] < revisions[1] <= before['record_revision'] < revisions[2] and
            replay == after and recovery['original_input_replay_unchanged'] is True and
            recovery['receipt_evidence'] == {'acknowledged_before': 2, 'retained': 2, 'lost': 0, 'changed': 0},
            'pre-fault replay changed canonical state or receipt order')
    require(all(positive(recovery['client_stream'][k]) for k in ('ack', 'position_sequence')) and
            recovery['successor_after']['topology_version'] > recovery['source_before']['topology_version'],
            'missing resumed client stream or successor topology advance')
    return {'before': before, 'after': after, 'replay_unchanged': True,
            'retained_receipts': len(original), 'fresh_receipt_revision': revisions[-1]}


def verify_probes(probes, timeline):
    permit, operator_seen = (timeline[k] for k in ('fault_permit_ns', 'operator_applied_observed_ns'))
    require([row['phase'] for row in probes[:2]] == ['initial_view', 'view_before_permit'] and
            all(row['outcome'] == 'ok' and row['end_ns'] <= permit for row in probes[:2]), 'no successful initial or pre-permit view')
    result = {'last_healthy_view_ns': probes[1]['end_ns']}
    counts = defaultdict(Counter)
    prev = 0
    for i, row in enumerate(probes):
        phase, outcome = row['phase'], row['outcome']
        start, end = row['start_ns'], row['end_ns']
        require(positive(start) and positive(end) and prev <= start <= end, 'client probe timestamps are not serial')
        prev = end
        busy = outcome == 'http_429' and row.get('code') == 'session_busy'
        if row.get('code') == 'session_busy':
            require(busy and i >= 2 and start >= permit and phase in ('view', 'fresh_input'),
                    'invalid Gateway session_busy response')
        if i < 2:
            continue
        require(start >= permit and phase in ('source_health', 'view', 'fresh_input') and
                (outcome in UNAVAILABLE or busy or outcome == 'ok' or outcome == 'incomplete' and phase == 'view'),
                'invalid post-permit probe')
        counts[phase][outcome] += 1
        if phase == 'source_health':
            require(start >= operator_seen and 'source_unavailable_ns' not in result, 'direct source probe is outside fault phase')
            if outcome != 'ok':
                result.update(source_unavailable_ns=end, source_probe_outcome=outcome)
        elif phase == 'view':
            require('first_recovered_view_ns' not in result, 'view probe continued after recovery')
            if outcome != 'ok':
                result.setdefault('first_unavailable_view_ns', end)
            elif 'source_unavailable_ns' in result:
                result['first_recovered_view_ns'] = end
            else:
                result['last_healthy_view_ns'] = end
        else:
            require('source_unavailable_ns' in result and 'first_recovered_input_ns' not in result, 'input probe is outside source loss phase')
            if outcome == 'ok':
                result['first_recovered_input_ns'] = end
            else:
                result.setdefault('first_unavailable_input_ns', end)
    require('first_recovered_view_ns' in result and 'first_recovered_input_ns' in result,
            'missing successful recovery view or input probe')
    for key in ('first_unavailable_view_ns', 'first_unavailable_input_ns'):
        require(result.get(key) == timeline.get(key), f'raw probe disagrees with {key}')
    require(all(timeline[k] == v for k, v in result.items()), 'raw probes disagree with reported recovery timeline')
    recovered_input, recovered_view = (result[key] for key in ('first_recovered_input_ns', 'first_recovered_view_ns'))
    finish = max(recovered_input, recovered_view)
    durations = {'client_recovery_upper_bound_ns': finish - permit, 'fresh_input_from_permit_ns': recovered_input - permit,
                 'fresh_view_from_permit_ns': recovered_view - permit,
                 'observed_view_gap_ns': recovered_view - result['last_healthy_view_ns']}
    require(durations['client_recovery_upper_bound_ns'] == max(durations['fresh_input_from_permit_ns'], durations['fresh_view_from_permit_ns']),
            'independent duration computation disagrees')
    reduced = sum(row['outcome'] == 'incomplete' for row in probes[2:])
    unavailable = sum(row['outcome'] in UNAVAILABLE for row in probes[2:])
    session_busy = sum(row['outcome'] == 'http_429' and row.get('code') == 'session_busy' for row in probes[2:])
    require(reduced == sum(values['incomplete'] for values in counts.values()) and
            unavailable == sum(values[status] for values in counts.values() for status in UNAVAILABLE) and
            session_busy == sum(values['http_429'] for values in counts.values()), 'probe outcome counts disagree')
    return result, durations, {'counts_by_phase': {k: dict(v) for k, v in counts.items()},
                              'reduced_probes': reduced, 'unavailable_probes': unavailable,
                              'session_busy_probes': session_busy,
                              'observation_scope': 'each client phase through its first recovered probe', 'raw_samples': probes}


def verify_frames(probes, held, reported_stream):
    ack = 0
    sequence = 0
    for row in probes:
        phase, outcome = row['phase'], row['outcome']
        view = phase in VIEW_PHASES and outcome in ('ok', 'incomplete')
        require(('frame' in row) == view, 'raw frame evidence does not match the probe phase and outcome')
        if not view:
            continue
        frame = row['frame']
        require(isinstance(frame, dict) and set(frame) == {'position_sequence', 'reliable', 'actor_update'},
                'invalid session frame evidence')
        next_sequence = frame['position_sequence']
        require(positive(next_sequence) and next_sequence > sequence, 'position sequence did not advance')
        sequence = next_sequence
        reliable = frame['reliable']
        if reliable is not None:
            require(isinstance(reliable, dict) and set(reliable) == {'sequence', 'reset'} and
                    positive(reliable['sequence']) and reliable['sequence'] > ack and
                    type(reliable['reset']) is bool and (ack == 0 or not reliable['reset']),
                    'reliable sequence did not advance or reset an acknowledged session')
            ack = reliable['sequence']
        actor = frame['actor_update']
        if actor is not None:
            require(isinstance(actor, dict) and set(actor) == {'entity', 'version', 'position'} and
                    positive(actor['entity']) and actor['entity'] == held['entity'] and
                    positive(actor['version']) and actor['version'] == held['view_version'] and
                    point(actor['position']) and actor['position'] == held['position'],
                    'frame actor does not match the held canonical entity, version and position')
        derived = 'ok' if ack and actor is not None else 'incomplete'
        require(outcome == derived, 'raw frame does not establish the reported observation outcome')
    stream = {'ack': ack, 'position_sequence': sequence}
    require(reported_stream == stream, 'raw frames and reported final client stream disagree')
    return stream


def unique_fields(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), 'repeated JSON field in the artifact')
    return result


def nonfinite(_):
    raise ValueError('nonfinite JSON number in the artifact')


def decode(raw):
    result = json.loads(raw, object_pairs_hook=unique_fields, parse_constant=nonfinite)
    require(isinstance(result, dict), 'expected a JSON object in the artifact')
    return result


def read_evidence(root, name, *, limit=None):
    if limit is None:
        limit = EVIDENCE_LIMITS[name]
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(root / name, flags), 'rb') as source:
        require(stat.S_ISREG(os.fstat(source.fileno()).st_mode), f'{name} must be a regular file')
        content = source.read(limit + 1)
    require(len(content) <= limit, f'{name} exceeds its evidence limit')
    return content


def verify_endpoints(recovery):
    endpoints = recovery['endpoints']
    require(isinstance(endpoints, dict) and set(endpoints) == {'gateway', 'source', 'successor'} and
            all(isinstance(url, str) and url for url in endpoints.values()) and len(set(endpoints.values())) == 3,
            'missing distinct Gateway, source and standby origins')
    loopback = recovery['mode'] == 'loopback_smoke'
    for url in endpoints.values():
        parts = urlsplit(url)
        require(parts.scheme in ('https', 'http') and parts.hostname and (parts.port is None or parts.port > 0) and
                not (parts.username or parts.password or parts.path or parts.query or parts.fragment),
                'invalid endpoint origin in this artifact')
        try:
            literal = ip_address(parts.hostname)
        except ValueError:
            require(not loopback and not parts.hostname.endswith('.localhost') and parts.hostname != 'localhost',
                    'endpoint origin does not match the claimed execution mode')
        else:
            if literal.version == 6 and literal.ipv4_mapped is not None:
                literal = literal.ipv4_mapped
            require(literal.is_loopback == loopback and not (literal.is_unspecified or literal.is_multicast or
                                                            literal.is_link_local),
                    'endpoint origin does not match the claimed execution mode')
    return endpoints


def verify_identity(recovery, armed, permit, markers, endpoints):
    source, successor = (recovery[key] for key in ('source', 'successor'))
    require(source != successor and all(isinstance(value, str) and value for value in (source, successor, recovery['cell'])),
            'invalid authority route identity')
    nonce = armed['nonce']
    require(isinstance(nonce, str) and re.fullmatch('[0-9a-f]{32}', nonce) and
            positive(armed['player']) and armed['player'] == recovery['player'] and
            all(marker.strip() == nonce.encode() for marker in markers),
            'fault marker or armed player does not identify this recovery run')
    for record in (armed, permit):
        require(record['nonce'] == nonce and record['source'] == source and record['successor'] == successor and
                record['source_endpoint'] == endpoints['source'] and record['successor_endpoint'] == endpoints['successor'],
                'fault evidence binds a different source, standby or nonce')
    baseline, standby, promoted = (recovery[key] for key in ('source_before', 'successor_before', 'successor_after'))
    for preflight in (baseline, standby, promoted):
        require(isinstance(preflight, dict) and set(preflight) == {'topology_version', 'incarnation'} and
                positive(preflight['topology_version']) and isinstance(preflight['incarnation'], str) and
                bool(preflight['incarnation']), 'missing current topology or Worker incarnation')
    require(baseline['topology_version'] == standby['topology_version'] < promoted['topology_version'] and
            baseline['incarnation'] != standby['incarnation'] == promoted['incarnation'] and
            recovery['armed_source_rechecked'] is True and recovery['armed_standby_rechecked'] is True and
            permit['source_state'] == baseline and permit['successor_state'] == standby,
            'prearmed source or standby changed before the permit or at takeover')
    return nonce


def verify_run(root, *, world=None, space=None):
    raw = {name: read_evidence(root, name) for name in EVIDENCE_LIMITS}
    recovery, armed, permit = (decode(raw[name]) for name in ('recovery.json', 'armed.json', 'fault-permit.json'))
    version = recovery.get('evidence_version')
    require(type(version) is int and version == 1, 'unsupported Gateway recovery evidence version')
    require(recovery['status'] == 'passed' and recovery['mode'] in RECOVERY_MODES, 'recovery capture did not pass')
    require(all(isinstance(recovery[key], str) and recovery[key] for key in ('world', 'space')) and
            (world is None or world == recovery['world']) and (space is None or space == recovery['space']),
            'captured World or Space does not match the expected scope')
    endpoints = verify_endpoints(recovery)
    nonce = verify_identity(recovery, armed, permit, (raw['fault-request'], raw['fault-applied']), endpoints)
    snapshots = verify_snapshots(recovery, nonce)
    timeline = recovery['timeline']
    notified = timeline['operator_applied_observed_ns']
    permit_ns = timeline['fault_permit_ns']
    require(positive(permit_ns) and positive(notified) and positive(permit['permit_monotonic_ns']) and
            permit['permit_monotonic_ns'] == permit_ns <= notified,
            'invalid fault permit or operator action chronology')
    probes = [decode(line) for line in raw['client-probes.jsonl'].splitlines()]
    _, durations, observations = verify_probes(probes, timeline)
    reported = recovery['timings']
    require(reported == durations and all(positive(value) for value in reported.values()),
            'reported timing bounds differ from the reconstructed monotonic evidence')
    deadline = recovery['recovery_timeout_ns']
    require(positive(deadline) and deadline <= 300_000_000_000 and deadline % 1_000_000_000 == 0 and
            durations['client_recovery_upper_bound_ns'] <= deadline,
            'recovered client exceeded the recorded recovery deadline')
    limit = recovery['allowed_client_recovery_ms']
    require(limit is None or positive(limit) and durations['client_recovery_upper_bound_ns'] <= limit * 1_000_000,
            'recovered client exceeded the configured recovery gate')
    stream = verify_frames(probes, snapshots['before'], recovery['client_stream'])
    receipt_evidence = recovery['receipt_evidence']
    require(all(type(value) is int for value in receipt_evidence.values()), 'invalid acknowledged input receipt count')
    return {
        'status': 'verified',
        'evidence_version': version,
        'mode': recovery['mode'],
        'physical_host_verification': 'external',
        'fault_evidence': 'nonce_bound_operator_marker_and_source_endpoint_unavailability',
        'world': recovery['world'], 'space': recovery['space'], 'cell': recovery['cell'], 'player': recovery['player'],
        'source': {'node': recovery['source'], **recovery['source_before']},
        'successor': {'node': recovery['successor'], **recovery['successor_after']},
        'timings': durations, 'recovery_timeout_ns': deadline, 'allowed_client_recovery_ms': limit,
        'client_stream': stream, 'probe_counts': observations['counts_by_phase'],
        'session_busy_probes': observations['session_busy_probes'],
        'receipt_evidence': receipt_evidence, 'receipt_scope': 'acknowledged_test_inputs',
        'fresh_successor_revision': snapshots['fresh_receipt_revision'],
        'original_input_replay_unchanged': snapshots['replay_unchanged'],
        'sha256': {name: hashlib.sha256(content).hexdigest() for name, content in raw.items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_dir', type=Path)
    parser.add_argument('--world', help='expected World ID')
    parser.add_argument('--space', help='expected Space ID')
    args = parser.parse_args()
    try:
        result = verify_run(args.run_dir, world=args.world, space=args.space)
    except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError) as err:
        parser.exit(1, f'Gateway recovery evidence: {err}\n')
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == '__main__':
    main()
