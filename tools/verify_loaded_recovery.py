#!/usr/bin/env python3
"""Check a loaded Worker recovery using stored evidence from one Linux boot."""

import argparse
import base64
from calendar import timegm
from collections import Counter, defaultdict
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import time


NS_PER_MS = 1_000_000
CLOCK_TOLERANCE_NS = 25 * NS_PER_MS
STATE = ('entity', 'deleted', 'version', 'view_version', 'position', 'velocity')
ZERO = {'X': 0, 'Y': 0}
UNAVAILABLE = {'http_502', 'http_503', 'http_504', 'transport_unavailable'}
PLACEMENT_MODES = {'coupled-cross-all': 'coupled', 'sticky-cross-all': 'sticky'}
PLACEMENT_TIMER_SECONDS = 90


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_text())


def rows(path):
    with path.open() as file:
        for line in file:
            yield json.loads(line)


def sha256(path):
    with path.open('rb') as data:
        return hashlib.file_digest(data, 'sha256').hexdigest()


def nonnegative(value):
    return type(value) is int and value >= 0


def positive(value):
    return nonnegative(value) and value > 0


def verify_build(root, directory):
    manifest = directory / 'build.json'
    build = read(manifest if manifest.is_file() else root / 'build.json')
    require(re.fullmatch('[0-9a-f]{40}', build['commit']) and build['images'] and
            {'worldd', 'bot', 'gatewayd', 'worldctl', 'loadedrecovery', 'etcd'} <= set(build['sha256']),
            'incomplete fixture build identity')
    require(all(re.fullmatch('[a-z][a-z0-9_-]*', name) and re.fullmatch('[0-9a-f]{64}', digest)
                for name, digest in build['sha256'].items()), 'invalid binary digest')
    attestation = directory / 'binary-sha256.json'
    if attestation.is_file():
        require(read(attestation) == build['sha256'], 'container binary digests differ from host build')
        return build
    for program, digest in build['sha256'].items():
        require(sha256(root / 'fixture' / 'bin' / program) == digest, f'{program} binary digest differs')
    return build


def verify_bot(bot, build, operator, offered):
    require(bot['os'] == 'linux' and bot['scenario'] == 'mmo' and bot['backend'] == 'mesh' and bot['paced'] and
            bot['git_commit'] == build['commit'] and bot['git_modified'] is False, 'Bot did not use the expected Linux workload/build')
    start, end = (bot[f'workload_{side}_unix_ns'] for side in ('started', 'ended'))
    workload, setup = (bot[name] for name in ('workload', 'setup'))
    require(positive(start) and end > start and workload['elapsed_ns'] == end - start and
            operator['bot_start_marker_unix_ns'] == start,
            'Bot workload wall interval disagrees with recorded elapsed time')
    require(bot['entities_requested'] == bot['entities_spawned'] and setup['errors'] == 0,
            'fault experiment did not finish Bot setup')
    counters = {key: {name: item[name] for name in ('attempts', 'errors')} for key, item in workload['operations'].items()}
    require(all(nonnegative(row['errors']) and nonnegative(row['attempts']) and row['errors'] <= row['attempts'] for row in counters.values()) and
            all(sum(row[key] for row in counters.values()) == workload[key] for key in ('errors', 'attempts')),
            'inconsistent Bot operation counters')
    schedule = bot['round_schedule']
    requested, completed = bot['rounds_requested'], bot['rounds_completed']
    started, missed, interrupted, overran = (schedule[x] for x in ('started', 'missed', 'interrupted', 'overran_slot'))
    require(positive(requested) and all(nonnegative(x) for x in (completed, started, missed, interrupted, overran)) and
            started + missed == requested and completed + interrupted == started and overran <= started,
            'inconsistent offered-round accounting')
    duration, interval = bot['duration_requested_ns'], bot['round_interval_ns']
    require(positive(duration) and positive(interval) and (requested - 1) * interval < duration <= requested * interval,
            'offered rounds do not match the configured duration and interval')
    require(positive(bot['movers']), 'no movement was offered')
    planned = requested * bot['movers']
    observed = counters.get('input', {}).get('attempts', 0)
    require(observed <= planned and planned == sum(bot['movers'] for _ in range(requested)), 'MMO input offer exceeds the configured rounds')
    require(all(offered[key] == value for key, value in schedule.items()) and
            offered['expected_input_attempts'] == planned and offered['input_attempts'] == observed and
            offered['rounds_requested'] == requested and offered['rounds_completed'] == completed and
            offered['duration_requested_ns'] == duration and offered['round_interval_ns'] == interval,
            'offered-round summary disagrees with Bot counters')
    issues = []
    for name, value in (('missing_rounds', missed), ('interrupted_rounds', interrupted), ('overran_slots', overran),
                        ('unoffered_inputs', planned - observed), ('workload_errors', workload['errors']),
                        ('bot_exit_code', operator['bot_exit_code'])):
        if value:
            issues.append(name)
    if end - start != duration:
        issues.append('observed_duration_differs')
    return {'window_unix_ns': [start, end], 'config': {k: bot[k] for k in (
        'entities_spawned', 'world_nodes', 'movers', 'observers', 'round_interval_ns', 'duration_requested_ns', 'seed',
        'tick_interval_ns', 'parallelism', 'distribution')}, 'requested_rounds': requested, 'completed_rounds': completed,
        'schedule': schedule, 'input_target': planned, 'operations': counters, 'errors': workload['errors'],
        'max_round_start_lag_ns': bot.get('cadence_lag_ns', {}).get('max'), 'issues': issues,
        'reported_schedule_failures': offered['failures'], 'aggregate_error_scope': 'entire workload window'}


def verify_snapshots(recovery, nonce):
    before, after, replay = (recovery[k] for k in ('before', 'after', 'after_replay'))
    player = recovery['player']
    require(positive(player) and recovery['gateway_scope'] == {k: recovery[k] for k in ('world', 'space')} and
            recovery['armed_source_rechecked'] is True, 'missing original session scope or fault boundary check')
    ids = ['command:mmo:' + hashlib.sha256(f'input:{player}:{nonce}-{suffix}'.encode()).hexdigest()
           for suffix in ('walk', 'hold', 'resumed')]
    for row in (before, after, replay):
        require(row['entity'] == player and row['deleted'] is False and row['velocity'] == ZERO and
                row['position'].keys() == ZERO.keys() and row['cell'] == recovery['cell'] and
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
                receipt['epoch'] == record['epoch'] and positive(receipt['revision']) and receipt['revision'] <= record['record_revision'] and
                positive(receipt['version']) and receipt['version'] <= record['version'] and
                positive(receipt['view_version']) and receipt['view_version'] <= record['view_version'], 'unproved applied receipt')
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
        require(positive(start) and prev <= start <= end, 'client probe timestamps are not serial')
        prev = end
        if i < 2:
            continue
        require(start >= permit and phase in ('source_health', 'view', 'fresh_input') and
                (outcome in UNAVAILABLE or outcome == 'ok' or outcome == 'incomplete' and phase == 'view'), 'invalid post-permit probe')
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
    require(reduced == sum(values['incomplete'] for values in counts.values()) and
            unavailable == sum(values[status] for values in counts.values() for status in UNAVAILABLE), 'probe outcome counts disagree')
    return result, durations, {'counts_by_phase': {k: dict(v) for k, v in counts.items()},
                              'reduced_probes': reduced, 'unavailable_probes': unavailable,
                              'observation_scope': 'each client phase through its first recovered probe', 'raw_samples': probes}


def clock_offset(pair):
    require(positive(pair['monotonic_ns']) and positive(pair['unix_ns']), 'missing paired kernel clock observation')
    return pair['unix_ns'] - pair['monotonic_ns']


def verify_clock(operator, timeline, client, bot_window):
    before, after = operator['clock_before'], operator['clock_after']
    kill_start, kill_end, bot_exit = (operator[k] for k in (
        'fault_started_monotonic_ns', 'fault_completed_monotonic_ns', 'bot_exited_monotonic_ns'))
    permit, observed = (timeline[key] for key in ('fault_permit_ns', 'operator_applied_observed_ns'))
    recovered = max(client['first_recovered_input_ns'], client['first_recovered_view_ns'])
    source_down = client['source_unavailable_ns']
    recovery_exit = operator['recovery_exited_monotonic_ns']
    require(before['monotonic_ns'] <= permit <= kill_start <= kill_end <= observed <=
            source_down <= min(client['first_recovered_input_ns'], client['first_recovered_view_ns']) <= recovered <= recovery_exit <=
            bot_exit <= after['monotonic_ns'], 'operator, fault permit, client observations and Bot exit are out of kernel-clock order')
    require(operator['fault_kind'] == 'SIGKILL' and operator['source_exit_code'] == -9 and operator['bot_alive_at_fault'] is True and
            operator['bot_alive_at_recovery'] is True and
            positive(operator['source_pid']) and positive(operator['bot_pid']) and operator['source_pid'] != operator['bot_pid'] and
            re.fullmatch('[0-9a-f-]{36}', operator['boot_id']), 'no observed source SIGKILL and live independent Bot process')
    offsets = [clock_offset(before), clock_offset(after), clock_offset({
        'monotonic_ns': kill_end, 'unix_ns': operator['fault_wall_unix_ns']})]
    low, high = min(offsets), max(offsets)
    require(high - low <= CLOCK_TOLERANCE_NS, 'wall/monotonic clock offset changed during the run')
    lo, hi = bot_window
    contained = [permit + low - CLOCK_TOLERANCE_NS, recovered + high + CLOCK_TOLERANCE_NS]
    require(lo <= contained[0] <= operator['fault_wall_unix_ns'] <= contained[1] <= hi and
            before['unix_ns'] <= lo and hi <= after['unix_ns'], 'recovery interval is not contained in the loaded Bot window')
    return {'boot_id': operator['boot_id'], 'offset_samples_ns': offsets, 'offset_tolerance_ns': CLOCK_TOLERANCE_NS,
            'recovery_wall_bounds_unix_ns': contained, 'fault_started_ns': kill_start, 'fault_completed_ns': kill_end,
            'source_unavailable_ns': source_down, 'recovered_ns': recovered, 'bot_exited_ns': bot_exit,
            'recovery_process_exited_ns': recovery_exit,
            'bot_pid_alive_at_fault': operator['bot_pid'], 'source_pid': operator['source_pid']}


def check_scrape_clock(row, timing):
    lo, hi = min(timing['offset_samples_ns']), max(timing['offset_samples_ns'])
    for side in ('started', 'ended'):
        observed = clock_offset({'unix_ns': row[f'{side}_unix_ns'], 'monotonic_ns': row[f'{side}_monotonic_ns']})
        require(lo - CLOCK_TOLERANCE_NS <= observed <= hi + CLOCK_TOLERANCE_NS,
                'scrape does not share the operator wall/monotonic clock')
    require(row['started_monotonic_ns'] <= row['ended_monotonic_ns'], 'scrape timestamps are reversed')


def worker_progress(directory, operator, timing):
    others = operator['unaffected_workers']
    require(others and len(set(others)) == len(others) and not set(others) & {operator['source'], operator['successor']},
            'invalid unaffected active Worker identities')
    by_worker, errors = defaultdict(list), defaultdict(Counter)
    for row in rows(directory / 'worker-ticks.jsonl'):
        check_scrape_clock(row, timing)
        worker = row['worker']
        during = timing['source_unavailable_ns'] <= row['started_monotonic_ns'] <= row['ended_monotonic_ns'] <= timing['recovered_ns']
        if 'error' in row and during:
            errors[worker][row['error']] += 1
        if worker in others and 'error' not in row:
            require(nonnegative(row['attempts']) and nonnegative(row['failures']) and row['attempts'] >= row['failures'],
                    'invalid Worker Tick counters')
            motion = row.get('motion_batches', {}).get('rows_acknowledged')
            require(motion is None or nonnegative(motion), 'invalid acknowledged motion-row counter')
            by_worker[worker].append([row['started_monotonic_ns'], row['ended_monotonic_ns'], row['attempts'], row['failures'], motion])
    progress, overlap = {}, []
    for worker in sorted(others):
        samples = by_worker[worker]
        require(all(a[1] <= b[0] for a, b in zip(samples, samples[1:])), f'{worker} scrape order changed')
        require(all(a[2] <= b[2] and a[3] <= b[3] and a[2] - a[3] <= b[2] - b[3] and
                    (a[4] is None or b[4] is None or a[4] <= b[4]) for a, b in zip(samples, samples[1:])),
                f'{worker} counters reset')
        if any(x[1] < timing['fault_completed_ns'] for x in samples) and any(x[0] > timing['recovered_ns'] for x in samples):
            overlap.append(worker)
        interior = [x for x in samples if timing['source_unavailable_ns'] <= x[0] <= x[1] <= timing['recovered_ns']]
        if len(interior) < 2:
            continue
        first, last = interior[0], interior[-1]
        successful = (last[2] - first[2]) - (last[3] - first[3])
        require(successful == sum((b[2] - b[3]) - (a[2] - a[3]) for a, b in zip(interior, interior[1:])),
                f'{worker} independent success-counter check disagrees')
        motion = last[4] - first[4] if first[4] is not None and last[4] is not None else None
        if all(x[4] is not None for x in interior):
            require(motion == sum(b[4] - a[4] for a, b in zip(interior, interior[1:])), f'{worker} motion counter disagreement')
        progress[worker] = {'successful_ticks': successful, 'motion_rows_acknowledged': motion, 'samples': interior}
    moving = [worker for worker, value in progress.items() if (value['motion_rows_acknowledged'] or 0) > 0]
    ticking = [worker for worker, value in progress.items() if value['successful_ticks'] > 0]
    require(ticking or moving or overlap, 'no unaffected samples establish activity during or around the confirmed outage')
    if ticking and moving:
        proof = 'ticks_and_motion_during_outage'
    elif ticking:
        proof = 'ticks_during_outage'
    elif moving:
        proof = 'motion_during_outage'
    else:
        proof = 'bot_overlap_only'
    return {'proof': proof,
            'sample_window_ns': [timing['source_unavailable_ns'], timing['recovered_ns']],
            'progress_by_worker': progress, 'motion_workers': moving, 'tick_workers': ticking,
            'workers_with_samples_on_both_sides': overlap, 'scrape_errors_during_outage': {k: dict(v) for k, v in errors.items()}}


def verify_membership(directory, storage):
    layout = read(directory / 'etcd-layout.json')
    configured = layout['configured_members']
    peers = {m['peer'] for m in configured}
    require(len(configured) == len(peers) == len({m['name'] for m in configured}) == 3, 'layout does not contain three voters')
    members, clusters = {}, set()
    for m in configured:
        name = m['name']
        require(re.fullmatch('[a-z0-9_-]+', name), 'invalid etcd member evidence name')
        with (directory / f'etcd-{name}.log').open() as file:
            log = [json.loads(line) for line in file if not re.match(r'^\d{4}/\d{2}/\d{2} ', line)]
        bootstrap = [row for row in log if row['msg'] == 'starting local member']
        start = [row for row in log if row['msg'] == 'starting an etcd server']
        add = [row for row in log if row['msg'] == 'added member']
        require(len(bootstrap) == len(start) == 1 and len(add) == 3 and not any(
            row['msg'] in ('promoted member', 'removed member', 'updated member') for row in log), f'{name} restarted or changed membership')
        cluster, local = (bootstrap[0][k] for k in ('cluster-id', 'local-member-id'))
        require(all(r['cluster-id'] == cluster and r['local-member-id'] == local and r['added-peer-is-learner'] is False and
                    len(r['added-peer-peer-urls']) == 1 for r in add), f'{name} has inconsistent bootstrap logs')
        mapping = {r['added-peer-id']: r['added-peer-peer-urls'][0] for r in add}
        require(set(mapping.values()) == peers and mapping.get(local) == m['peer'] and
                start[0]['advertise-client-urls'] == [m['client']], f'{name} membership does not match planned endpoints')
        backend, wal = Path(start[0]['data-dir']), start[0]['wal-dir']
        if 'backend_mount' in storage:
            require(Path(storage['backend_mount']) in backend.parents, f'{name} backend outside recorded mount')
        if 'wal_root' in layout:
            require(wal == m['wal_dir'] and Path(wal).parent.parent == Path(layout['wal_root']), f'{name} WAL outside recorded mount')
        members[name] = {'id': local, 'voters': mapping, 'wal_dir': wal, 'data_dir': str(backend)}
        clusters.add(cluster)
    ids = {m['id'] for m in members.values()}
    require(len(clusters) == 1 and len(ids) == 3 and all(set(m['voters']) == ids for m in members.values()), 'voters did not agree on membership')
    return {'cluster_id': next(iter(clusters)), 'voters': members}


def optional_resources(directory, membership, timing, window):
    manifest_path = directory / 'resource-observation.json'
    if not manifest_path.exists():
        return None
    manifest = read(manifest_path)
    require([manifest['workload_started_unix_ns'], manifest['workload_ended_unix_ns']] == window and
            manifest['marker_unix_ns'] == window[0], 'resource evidence targets a different workload interval')
    result = {'status': manifest['status'], 'errors': 0, 'voters': {}}
    sample_path = directory / 'resource-samples.jsonl'
    if not sample_path.exists():
        require(manifest['status'] == 'unavailable' and not manifest['in_window'], 'resource sample file missing')
        return result
    series = defaultdict(list)
    total = 0
    for row in rows(sample_path):
        total += 1
        check_scrape_clock(row, timing)
        require(window[0] <= row['started_unix_ns'] <= row['ended_unix_ns'] <= window[1], 'resource scrape outside workload')
        if 'error' in row:
            result['errors'] += 1
            continue
        if row['kind'] != 'etcd':
            continue
        require(row['name'] in membership['voters'], 'resource scrape belongs to an unexpected etcd voter')
        samples = row['series']
        observation = [row['started_monotonic_ns'], row['ended_monotonic_ns']] + [
            str(Decimal(samples[key])) for key in ('etcd_server_has_leader', 'etcd_server_is_leader',
                                                  'etcd_server_leader_changes_seen_total', 'process_start_time_seconds')]
        require(observation[2] in ('0', '1') and observation[3] in ('0', '1'), 'invalid voter role gauge')
        series[row['name']].append(observation)
    require(total == manifest['in_window'] and result['errors'] == manifest['in_window_errors'], 'resource manifest counts disagree')
    for member, samples in sorted(series.items()):
        require(len(samples) == manifest['coverage']['etcd'][member] and
                all(a[1] <= b[0] for a, b in zip(samples, samples[1:])), f'{member} resource sample counts/order disagree')
        result['voters'][member] = {'samples': samples, 'stable_role': all(s[2:] == samples[0][2:] for s in samples)}
    leaders = [name for name, voter in result['voters'].items() if voter['samples'][0][3] == '1']
    if (set(result['voters']) == set(membership['voters']) and len(leaders) == 1 and
            all(voter['stable_role'] and voter['samples'][0][2] == '1' for voter in result['voters'].values())):
        result['stable_sampled_leader'] = leaders[0]
    return result


def verify_fence(operator, snapshots):
    before, after = snapshots['before'], snapshots['after']
    armed, witness = operator['fence_before'], operator['fence_evidence']
    core = armed
    if operator.get('mode') in PLACEMENT_MODES:
        core = {key: value for key, value in armed.items() if key != 'placement'}
    require(core == {'status': 'armed', 'node': before['node'], 'epoch': before['epoch'],
                      'record_revision': before['record_revision']} and
            witness['status'] == 'passed' and witness['source'] == before['node'] and witness['successor'] == after['node'] and
            witness['cell'] == before['cell'] and witness['source_epoch'] == before['epoch'] and
            witness['successor_epoch'] == after['epoch'] and witness['source_record_revision'] == before['record_revision'] and
            witness['successor_record_revision'] == after['record_revision'], 'fencing witness does not match held-state snapshots')
    require(all(witness[key] is True for key in (
        'incarnation_changed', 'fence_changed', 'successor_bound_to_prearmed_member', 'held_state_preserved',
        'stale_store_write_fenced', 'stale_receipt_absent', 'record_unchanged')) and
        witness['stale_peer_http_status'] == 409 and witness['stale_peer_error_code'] == 'stale_authority',
        'storage or peer path did not fence the retired owner')
    return {'armed': armed, 'verified': witness}


def timer_unix_ns(value):
    stamp = re.fullmatch(r'(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z', value)
    require(stamp is not None, 'timer deadline is not canonical UTC')
    seconds = timegm(time.strptime(stamp[1], '%Y-%m-%dT%H:%M:%S'))
    return seconds * 1_000_000_000 + int((stamp[2] or '').ljust(9, '0'))


def placement_snapshot(row, actor, mode, expected_spatial_cell):
    ops = row['operations']
    require(row['sticky_ownership'] is (mode == 'sticky') and row['spatial_cell'] == expected_spatial_cell
            and (row['owner_cell'] != row['spatial_cell']) == (mode == 'sticky')
            and all(positive(row[key]) for key in ('epoch', 'record_revision', 'route_version',
                                                   'geometry_version', 'topology_revision')),
            'held actor did not exercise the expected placement policy')
    require(ops['entity'] == actor and ops['deleted'] is False and ops['velocity'] == ZERO and
            (ops['node'], ops['cell'], ops['epoch'], ops['record_revision']) ==
            (row['owner_node'], row['owner_cell'], row['epoch'], row['record_revision']),
            'canonical operations do not match the placement revision')
    point = ops['position']
    cells = [assignment['cell'] for assignment in row['assignments'] if
             all(assignment['bounds']['Min'][axis] <= point[axis] < assignment['bounds']['Max'][axis] for axis in ZERO)]
    require(cells == [row['spatial_cell']], 'the canonical position does not belong to the recorded spatial Cell')
    require(len(ops['receipts']) == 2, 'placement audit does not include the two exact timer operation keys')
    return ops


def verify_placement(operator, recovery, armed, schedule, timing, bot_window):
    mode = PLACEMENT_MODES[operator['mode']]
    spec = operator['placement_fixture']
    require(spec['mode'] == mode and spec['lease_seconds'] == 3 and spec['sticky_geometry'] is False,
            'fixture layout or membership lease does not match the selected placement arm')
    request = recovery['fixture_placement']
    timer_id = armed['nonce'] + '-placement-timer'
    due = bot_window[0] + PLACEMENT_TIMER_SECONDS * 1_000_000_000
    require(request == armed['fixture_placement'] and request['mode'] == mode and
            request['timer_id'] == timer_id and request['timer_at_unix_ns'] == due,
            'armed account is not bound to the original placement, timer and load window')
    source, successor, cell = (operator[key] for key in ('source', 'successor', 'cell'))
    initial_layout = {assignment['cell']: assignment for assignment in spec['assignments']}
    require(len(initial_layout) == len(spec['assignments']) and len(initial_layout) == 8 and
            initial_layout[cell]['node'] == source, 'invalid initial fixture layout')
    spatial = request['spatial_cell']
    held, home = initial_layout[spatial]['bounds'], initial_layout[cell]['bounds']
    require(request['position'] == {axis: (held['Min'][axis] + held['Max'][axis]) / 2 for axis in ZERO}
            and (spatial == cell if mode == 'coupled' else spatial != cell and held['Min']['X'] == home['Max']['X']),
            'probe did not choose the intended interior position')
    after_witness = operator['fence_evidence']
    require(after_witness['source_member_expired'] is True, 'canonical membership did not prove expiration after SIGKILL')
    before, after, settled = (operator['fence_before']['placement'], after_witness['placement'], schedule['settled'])
    before_ops, after_ops, settled_ops = (placement_snapshot(row, recovery['player'], mode, spatial)
                                         for row in (before, after, settled))
    require(all(row['owner_cell'] == cell and row['bounds'] == spec['bounds'] and not row['motion_barriers']
                for row in (before, after, settled)) and before['owner_node'] == source and
            after['owner_node'] == settled['owner_node'] == successor and
            settled['epoch'] == after['epoch'] == before['epoch'] + 1,
            'published successor did not preserve the fixed authority Cell or its former geometry')
    updated_layout = [assignment | {'node': successor} if assignment['cell'] == cell else assignment
                      for assignment in spec['assignments']]
    require(before['assignments'] == spec['assignments'] and after['assignments'] == settled['assignments'] == updated_layout
            and before['geometry_version'] == after['geometry_version'] == settled['geometry_version']
            and settled['route_version'] == after['route_version'] == before['route_version'] + 1
            and before['route_version'] == recovery['source_before']['topology_version']
            and after['route_version'] == recovery['successor_after']['topology_version']
            and settled['topology_revision'] == after['topology_revision'] > before['topology_revision'],
            'published standby changed geometry or assignments beyond the single source Cell route')
    for snapshot, ops in ((recovery['before'], before_ops), (recovery['after'], after_ops)):
        require({key: value for key, value in ops.items() if key != 'receipts'} ==
                {key: value for key, value in snapshot.items() if key != 'receipts'} and ops['position'] == request['position'],
                'Gateway and durable placement observations do not identify the same stationary actor')
    pending = before['pending_timers']
    command = {'Target': recovery['player'], 'Kind': 3, 'Vector': ZERO, 'Key': 'fixture-recovered-timer',
               'Component': {'Public': True, 'Data': base64.b64encode(timer_id.encode()).decode()}}
    require(len(pending) == 1 and pending == after['pending_timers'] and pending[0]['id'] == timer_id
            and pending[0].get('group', '') == '' and timer_unix_ns(pending[0]['at']) == due
            and pending[0]['command'] == command and not settled['pending_timers'],
            'the original timer command or deadline changed at takeover, or the settled timer remained pending')
    early, before_fire = before_ops['receipts']
    retained, after_fire = after_ops['receipts']
    final_schedule, fired = settled_ops['receipts']
    require(early == retained == final_schedule and early['id'] == 'schedule:' + timer_id and
            early['found'] is True and early['owner'] == source and early['epoch'] == before['epoch']
            and early['outcome'] == 'applied' and positive(early['revision']) and early['revision'] <= before['record_revision']
            and before_fire == after_fire == {'id': 'fire:' + timer_id, 'found': False},
            'the original scheduling receipt changed or the timer fired before takeover')
    require(fired['id'] == 'fire:' + timer_id and fired['found'] is True and fired['owner'] == successor
            and fired['epoch'] == after['epoch'] and fired['outcome'] == 'applied'
            and fired['revision'] == settled['record_revision'] > after['record_revision']
            and fired['version'] == settled_ops['version'] == after_ops['version'] + 1
            and fired['view_version'] == settled_ops['view_version'] == after_ops['view_version'] + 1
            and settled_ops['position'] == after_ops['position'] and schedule['component'] == command['Component']
            and schedule['schedule_replay'] == settled_ops and schedule['replay_unchanged'] is True,
            'the standby did not apply one timer outcome or replay changed its durable receipt and state')
    observed = schedule['observed_unix_ns']
    timer_mono = operator['timer_observed_monotonic_ns']
    high = max(timing['offset_samples_ns']) + CLOCK_TOLERANCE_NS
    require(schedule['status'] == 'settled' and operator['bot_alive_at_timer'] is True
            and timing['recovery_wall_bounds_unix_ns'][-1] < due <= observed <= timer_mono + high <= bot_window[1]
            and timing['recovery_process_exited_ns'] <= timer_mono <= timing['bot_exited_ns'],
            'safe recovery and timer settlement were not witnessed inside the original Bot window')
    return {'mode': mode, 'fixture': spec, 'armed': before, 'after_takeover': after, 'settlement': schedule,
            'timer_deadline_unix_ns': due, 'timer_observation_lateness_ns': observed - due}


def evidence_digests(directory, members, placement=False):
    required = ('storage-layout.json', 'operator.json', 'fixture.exit', 'bot-report.json', 'bot-schedule.json',
                'source-at-permit.prom', 'worker-ticks.jsonl', 'etcd-layout.json', 'recovery/recovery.json',
                'recovery/client-probes.jsonl', 'recovery/armed.json', 'recovery/fault-request',
                'recovery/fault-permit.json', 'recovery/fault-applied')
    if placement:
        required += ('command.json',)
    optional = ('build.json', 'binary-sha256.json', 'resource-observation.json', 'resource-samples.jsonl')
    names = (*required, *(f'etcd-{member}.log' for member in members),
             *(name for name in optional if (directory / name).is_file()))
    return {name: sha256(directory / name) for name in sorted(names)}


def verify_case(directory, build):
    operator = read(directory / 'operator.json')
    require(operator['mode'] == directory.name, 'operator evidence belongs to a different mode')
    exit_code = (directory / 'fixture.exit').read_text().strip()
    if exit_code != '0' or operator['status'] != 'passed':
        raise ValueError(f'fixture did not pass (exit {exit_code}, recovery exit {operator.get("recovery_exit_code")}); '
                         'inspect fixture.log and recovery/recovery.json')
    storage = read(directory / 'storage-layout.json')
    require(storage['system'] == 'Linux' and storage['kernel'] and
            storage['backend_fs'] not in ('', 'tmpfs') and storage['wal_fs'] not in ('', 'tmpfs'),
            'missing Linux kernel identity or ordinary storage mounts')
    if 'boot_id' in storage:
        require(storage['boot_id'] == operator['boot_id'], 'storage evidence was recorded in a different boot')
    bot = verify_bot(read(directory / 'bot-report.json'), build, operator, read(directory / 'bot-schedule.json'))
    evidence = directory / 'recovery'
    recovery = read(evidence / 'recovery.json')
    require(recovery['status'] == 'passed' and operator['recovery_exit_code'] == 0 and
            recovery['source'] == operator['source'] and recovery['successor'] == operator['successor'] and
            recovery['source'] != recovery['successor'], 'stock session recovery acceptance did not pass for the faulted Worker')
    armed, permission = (read(evidence / path) for path in ('armed.json', 'fault-permit.json'))
    nonce = armed['nonce']
    require(re.fullmatch('[0-9a-f]{32}', nonce) and permission['nonce'] == nonce and
            all((evidence / phase).read_text().strip() == nonce for phase in ('fault-request', 'fault-applied')) and
            armed['source'] == permission['source'] == operator['source'] and armed['source_endpoint'] == recovery['endpoints']['source'] and
            armed['player'] == recovery['player'],
            'fault permission or applied marker addresses another run or source')
    timeline = recovery['timeline']
    require(permission['permit_monotonic_ns'] == timeline['fault_permit_ns'], 'fault permit timestamp disagrees')
    standby, successor = operator['standby_before'], recovery['successor_after']
    require(operator['cell'] == recovery['cell'] and standby['incarnation'] == successor['incarnation'] and
            standby['incarnation'] != recovery['source_before']['incarnation'] and
            standby['topology_version'] == recovery['source_before']['topology_version'], 'successor differs from pre-fault standby')
    probes = list(rows(evidence / 'client-probes.jsonl'))
    client, durations, observation = verify_probes(probes, timeline)
    require(durations == recovery['timings'] and all(positive(v) for v in durations.values()), 'raw client timing disagrees with report')
    timing = verify_clock(operator, timeline, client, bot['window_unix_ns'])
    snapshots = verify_snapshots(recovery, nonce)
    fence = verify_fence(operator, snapshots)
    metrics = (directory / 'source-at-permit.prom').read_text().splitlines()
    source_real = [int(line.split()[1]) for line in metrics if line.startswith('dwe_world_real_entities ')]
    label_values = [line for line in metrics if line.startswith('dwe_world_worker_info{')]
    source_labels = {'node': recovery['source'], 'cell': recovery['cell'], 'world': recovery['world'],
                     'space': recovery['space'], 'incarnation': recovery['source_before']['incarnation']}
    require(len(source_real) == 1 and source_real[0] == operator['source_real_entities_at_fault'] and source_real[0] >= 2,
            'source scrape did not prove background entities alongside the held actor')
    require(len(label_values) == 1 and all(f'{key}="{value}"' in label_values[0] for key, value in source_labels.items()),
            'source metrics did not belong to the armed Worker incarnation')
    limit = recovery['allowed_client_recovery_ms']
    require(limit is None or durations['client_recovery_upper_bound_ns'] <= limit * NS_PER_MS, 'raw recovery duration exceeds its gate')
    workers = worker_progress(directory, operator, timing)
    placement = {}
    if operator['mode'] in PLACEMENT_MODES:
        command = read(directory / 'command.json')
        require(command.count('--mode') == 1 and command[-4:] == ['--mode', operator['mode'], '--output', '/evidence'],
                'recorded experiment command does not select the expected placement arm')
        require(bot['config'] == {
            'entities_spawned': 5000, 'world_nodes': 8, 'movers': 256, 'observers': 256,
            'round_interval_ns': 5_000_000_000, 'duration_requested_ns': 120_000_000_000, 'seed': 42,
            'tick_interval_ns': 50_000_000, 'parallelism': 16, 'distribution': 'cross-all',
        } and workers['proof'] != 'bot_overlap_only', 'placement arm did not use the fixed live MMO offer')
        placement['placement'] = verify_placement(operator, recovery, armed, operator['timer_evidence'],
                                                   timing, bot['window_unix_ns'])
    membership = verify_membership(directory, storage)
    resources = optional_resources(directory, membership, timing, bot['window_unix_ns'])
    return {'mode': operator['mode'], 'storage': storage, 'bot': bot, 'clock': timing, 'client': client,
            'recovery_durations_ns': durations, 'client_probe_evidence': observation, 'authority': snapshots, 'fence': fence,
            'source_real_entities_at_fault': source_real[0],
            'worker_progress': workers, 'membership': membership, 'resources': resources,
            'raw_sha256': evidence_digests(directory, membership['voters'], bool(placement)), **placement}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('modes', nargs='*')
    args = parser.parse_args()
    modes = args.modes or sorted(p.name for p in args.root.iterdir() if (p / 'operator.json').is_file())
    require(modes and len(set(modes)) == len(modes) and all(re.fullmatch('[a-z0-9_-]+', mode) for mode in modes),
            'no unique loaded recovery cases selected')
    cases, builds = {}, {}
    for mode in modes:
        try:
            directory = args.root / mode
            builds[mode] = verify_build(args.root, directory)
            result = verify_case(directory, builds[mode])
        except (OSError, KeyError, TypeError, ValueError) as err:
            raise ValueError(f'{mode}: {err}') from err
        cases[mode] = result
        duration = Decimal(result['recovery_durations_ns']['client_recovery_upper_bound_ns']) / NS_PER_MS
        print(f"{mode}: {duration:.3f} ms, {result['worker_progress']['proof']}, "
              f"{result['bot']['errors']} workload errors, {result['bot']['completed_rounds']}/{result['bot']['requested_rounds']} rounds")
    if PLACEMENT_MODES.keys() <= cases.keys():
        coupled, sticky = ('coupled-cross-all', 'sticky-cross-all')
        layouts = [{key: value for key, value in cases[arm]['placement']['fixture'].items() if key != 'mode'}
                   for arm in (coupled, sticky)]
        require(all(builds[coupled][key] == builds[sticky][key] for key in ('commit', 'sha256', 'fixture_sha256'))
                and cases[coupled]['bot']['config'] == cases[sticky]['bot']['config']
                and cases[coupled]['clock']['boot_id'] == cases[sticky]['clock']['boot_id']
                and all(cases[coupled]['storage'][key] == cases[sticky]['storage'][key]
                        for key in ('kernel', 'machine', 'wal_fs', 'backend_fs', 'etcd_version'))
                and layouts[0] == layouts[1], 'placement comparison arms do not share one build, host, layout and live offer')
    args.output.write_text(json.dumps({'builds': builds, 'cases': cases}, separators=(',', ':')) + '\n')


if __name__ == '__main__':
    main()
