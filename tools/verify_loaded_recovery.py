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
import sys
import time

import etcd_compaction
import loaded_durable_volumes as durable_volumes
from container_host_loss import exact_receipt, verify_majority
from loaded_gateway_majority import GATEWAY_MAJORITY_FILE, verify_gateway_majority
from loaded_recovery_cadence import summarize_unaffected_worker_cadence
from loaded_recovery_experiment import DURABLE_ENTRYPOINT, NATIVE_WORLD_BUILD, NOCOW_ENTRYPOINT, OWNER, fixture_platform, mount
from loaded_recovery_modes import (
    GUARDED_BACKUP_ACKS, GUARDED_BACKUP_ROUTE_EVIDENCE, GUARDED_BACKUP_ROUTE_FIELD, GUARDED_BACKUP_ROUTE_FLAG,
    GUARDED_INPUT_ENDPOINTS, LEASE_SECONDS, MODES, PLACEMENT_MODES, PLACEMENT_PAIR, PRECISE_WORKER_FAULT_FLAG, REPLICA_QUERY_PARALLELISM_FIELD,
    REPLICA_QUERY_PARALLELISM_FLAG, SEED, SETUP_BUDGET_FLAG,
    SOAK_COMPACTION_LIMIT_FLAG,
    STANDBY_COLD_READ_BATCHES, STANDBY_COLD_READ_BEFORE, STANDBY_COLD_READ_CONFIGS, STANDBY_COLD_READ_FIELD,
    STANDBY_COLD_READ_FLAG, STANDBY_COLD_READ_GAUGE, STANDBY_EARLY_FENCE_COUNTER, STANDBY_FAILURE_PROBE_BEFORE,
    STANDBY_FAILURE_PROBE_FIELD, STANDBY_FAILURE_PROBE_FLAG, STANDBY_FAILURE_PROBE_GAUGE, STICKY_25K_MODE, STICKY_25K_SOAK_MODE, STICKY_MODES, STRICT_OFFER_MODES, TICK_HZ, WORKER_FAULT_MAX_LAG_NS,
    WORKER_FAULT_TIME_PAIRS, recovery_process_timeout, setup_budget, setup_wait_elapsed, soak_compaction_tuning,
    validate_guarded_backup_route, validate_precise_fault_mode, validate_precise_fault_timing,
    validate_replica_query_parallelism, validate_standby_cold_read, validate_standby_failure_probe,
)
from multihost_tls_probe import quorum_result
from reconcile_checkpoint_receipts import read_json
from verify_gateway_recovery import ZERO, verify_probes, verify_run as verify_gateway_run, verify_snapshots
from verify_wal_media import check_nocow_mounts
from wal_media_experiment import BACKEND, MOUNTS, WAL, docker_build_target


NS_PER_MS = 1_000_000
CLOCK_TOLERANCE_NS = 25 * NS_PER_MS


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


def verify_fixture_platform(directory, build, bot):
    # Old fixtures ran arm64 unconditionally and may predate architecture metadata.
    staged = 'fixture_goarch' in build
    goarch = build.get('fixture_goarch', 'arm64')
    platform = fixture_platform(goarch)
    daemon = build.get('versions', {}).get('docker')
    if daemon is not None:
        require(docker_build_target(daemon) == goarch, 'recorded Docker architecture differs from staged fixture')
    env = build.get('build', {}).get('env_overrides')
    if env is not None:
        require((env.get('GOOS'), env.get('GOARCH')) == ('linux', goarch),
                'recorded binary build target differs from staged fixture')
    command_path = directory / 'command.json'
    if staged or command_path.is_file():
        command = read(command_path)
        flags = [i for i, arg in enumerate(command) if arg.split('=', 1)[0] == '--platform']
        require(command[:2] == ['docker', 'run'] and len(flags) == 1 and
                command[flags[0]:flags[0] + 2] == ['--platform', platform],
                'recorded Docker platform differs from staged fixture')
    if staged or 'architecture' in bot:
        require(bot.get('architecture') == goarch, 'Bot architecture differs from staged fixture')


def verify_mmo_round_recovery(bot, operator, counters, requested, *, enabled):
    require(('mmo_round_recovery' in bot) == enabled and operator.get('mmo_round_recovery', False) is enabled,
            'Bot report and operator must select the requested MMO round recovery mode')
    if not enabled:
        return None
    report = bot['mmo_round_recovery']
    fields = {'input_replays', 'inputs_recovered', 'frame_replays', 'frames_recovered'}
    require(isinstance(report, dict) and report.keys() == fields and all(nonnegative(value) for value in report.values()),
            'MMO round recovery requires four nonnegative replay and recovery counters')
    no_operations = {'attempts': 0, 'errors': 0}
    inputs = counters.get('input', no_operations)
    frames = counters.get('observation_frame', no_operations)
    observations = counters.get('observe', no_operations)
    require(frames['attempts'] <= requested, 'MMO round recovery recorded more logical frames than originally offered')
    require(positive(bot['observers']) and observations['attempts'] <= requested * bot['observers'],
            'MMO round recovery recorded more logical observations than originally offered')
    require(report['inputs_recovered'] <= min(report['input_replays'], inputs['attempts'] - inputs['errors']) and
            report['frames_recovered'] <= min(report['frame_replays'], frames['attempts'] - frames['errors']),
            'recovered requests exceed replay traffic or final logical successes')
    return report


def verify_bot(bot, build, operator, offered, *, mmo_round_recovery=False):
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
    replay = verify_mmo_round_recovery(bot, operator, counters, requested, enabled=mmo_round_recovery)
    result = {'window_unix_ns': [start, end], 'config': {k: bot[k] for k in (
        'entities_spawned', 'world_nodes', 'movers', 'observers', 'round_interval_ns', 'duration_requested_ns', 'seed',
        'tick_interval_ns', 'parallelism', 'distribution')}, 'requested_rounds': requested, 'completed_rounds': completed,
        'schedule': schedule, 'input_target': planned, 'operations': counters, 'errors': workload['errors'],
        'max_round_start_lag_ns': bot.get('cadence_lag_ns', {}).get('max'), 'issues': issues,
        'reported_schedule_failures': offered['failures'], 'aggregate_error_scope': 'entire workload window'}
    if replay is not None:
        result['mmo_round_recovery'] = replay
    return result


def clock_offset(pair):
    require(positive(pair['monotonic_ns']) and positive(pair['unix_ns']), 'missing paired kernel clock observation')
    return pair['unix_ns'] - pair['monotonic_ns']


def verify_setup_offer(build, operator, override):
    budget_fields = ('setup_budget_seconds', 'process_timeout_seconds')
    setup_budget(operator['mode'], override)
    if override is None:
        require(all(key not in build for key in budget_fields) and
                'setup_budget_seconds' not in operator and 'setup_wait' not in operator,
                'setup budget evidence does not match the default fixture')
        return
    offered = (override, recovery_process_timeout(operator['mode'], override))
    require(all(type(build.get(key)) is int and build[key] == value
                for key, value in zip(budget_fields, offered, strict=True)) and
            type(operator.get('setup_budget_seconds')) is int and operator['setup_budget_seconds'] == override,
            'setup budget manifest or operator differs from the selected fixture')


def verify_setup_wait(operator, bot_window, override):
    evidence = operator['setup_wait']
    started, observed = evidence['started'], evidence['marker_observed']
    before, after = operator['clock_before'], operator['clock_after']
    clock_offset(before)
    setup_offset, marker_offset, after_offset = (clock_offset(pair) for pair in (started, observed, after))
    elapsed = setup_wait_elapsed(evidence, bot_window[0], override)
    # The setup deadline is on the kernel monotonic clock. Use the actual
    # start-marker observation as the wall-clock anchor for the formal window.
    monotonic_window = [wall - marker_offset for wall in bot_window]
    require(before['monotonic_ns'] <= started['monotonic_ns'] <= monotonic_window[0] <= observed['monotonic_ns'] <
            monotonic_window[1] and
            max(observed['monotonic_ns'], monotonic_window[1] - CLOCK_TOLERANCE_NS) <=
            operator['bot_exited_monotonic_ns'] <= after['monotonic_ns'],
            'setup wait did not contain the Bot workload marker on the kernel clock')
    require(abs(marker_offset - after_offset) <= CLOCK_TOLERANCE_NS,
            'wall/monotonic clock offset changed during the formal workload')
    return {'budget_seconds': override, 'observed_wait_ns': elapsed,
            'process_timeout_seconds': recovery_process_timeout(operator['mode'], override),
            'started': started, 'marker_observed': observed, 'workload_monotonic_ns': monotonic_window,
            'wall_offset_change_during_setup_ns': marker_offset - setup_offset}


def verify_clock(operator, timeline, client, bot_window, *, setup_wait=None):
    after = operator['clock_after']
    before = operator['clock_before'] if setup_wait is None else setup_wait['marker_observed']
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
            (setup_wait is not None or before['unix_ns'] <= lo) and hi <= after['unix_ns'],
            'recovery interval is not contained in the loaded Bot window')
    window = {} if setup_wait is None else {'workload_monotonic_ns': setup_wait['workload_monotonic_ns'],
                                           'workload_unix_ns': bot_window}
    return {'boot_id': operator['boot_id'], 'offset_samples_ns': offsets, 'offset_tolerance_ns': CLOCK_TOLERANCE_NS,
            'recovery_wall_bounds_unix_ns': contained, 'fault_started_ns': kill_start, 'fault_completed_ns': kill_end,
            'source_unavailable_ns': source_down, 'recovered_ns': recovered, 'bot_exited_ns': bot_exit,
            'recovery_process_exited_ns': recovery_exit,
            'bot_pid_alive_at_fault': operator['bot_pid'], 'source_pid': operator['source_pid'], **window}


def verify_precise_worker_fault(operator, permission, timing, bot_window, leader):
    observation = operator['worker_fault_timing']
    scheduled = bot_window[0] + MODES[operator['mode']].worker_fault_seconds * 1_000_000_000
    permit = permission['permit_monotonic_ns']
    validate_precise_fault_timing(observation, scheduled, permit)
    returned = observation['signal_returned']
    offsets = [*timing['offset_samples_ns'], *(clock_offset(observation[key]) for key in WORKER_FAULT_TIME_PAIRS),
               clock_offset(returned)]
    started = observation['preparation_started']['monotonic_ns']
    prekill = observation['prekill']
    require(max(offsets) - min(offsets) <= CLOCK_TOLERANCE_NS and
            leader['recovered_monotonic_ns'] <= started and
            prekill['monotonic_ns'] == timing['fault_started_ns'] and
            prekill['monotonic_ns'] <= returned['monotonic_ns'] <= timing['fault_completed_ns'] and
            prekill['unix_ns'] <= returned['unix_ns'] <= scheduled + WORKER_FAULT_MAX_LAG_NS,
            'precise Worker fault does not match the loaded clocks or the confirmed prior Leader recovery')
    if operator.get('standby_leader_writes', False):
        require(operator['standby_preference_samples']['before']['ended_ns'] <= started,
                'standby Leader evidence was not captured before precise Worker fault preparation')
    return {**observation, 'permit_age_ns': prekill['monotonic_ns'] - permit,
            'kill_lag_ns': prekill['unix_ns'] - scheduled,
            'kill_lag_upper_bound_ns': returned['unix_ns'] - scheduled}


def check_scrape_clock(row, timing, *, allow_outside_workload=False):
    lo, hi = min(timing['offset_samples_ns']), max(timing['offset_samples_ns'])
    started, ended = ({'unix_ns': row[f'{side}_unix_ns'], 'monotonic_ns': row[f'{side}_monotonic_ns']}
                      for side in ('started', 'ended'))
    offsets = [clock_offset(pair) for pair in (started, ended)]
    require(started['monotonic_ns'] <= ended['monotonic_ns'], 'scrape timestamps are reversed')
    if 'workload_monotonic_ns' in timing:
        require(started['unix_ns'] <= ended['unix_ns'], 'scrape timestamps are reversed')
        if allow_outside_workload:
            wall_begin, wall_end = timing['workload_unix_ns']
            mono_begin, mono_end = timing['workload_monotonic_ns']
            # Both clocks must place the entire scrape outside the formal window.
            # Check boundary scrapes against the formal clock when either axis overlaps.
            if (ended['unix_ns'] < wall_begin and ended['monotonic_ns'] < mono_begin - CLOCK_TOLERANCE_NS or
                    started['unix_ns'] > wall_end and started['monotonic_ns'] > mono_end + CLOCK_TOLERANCE_NS):
                return False
        require(max(hi, *offsets) - min(lo, *offsets) <= CLOCK_TOLERANCE_NS,
                'scrape does not share the formal workload wall/monotonic clock')
    else:
        require(all(lo - CLOCK_TOLERANCE_NS <= observed <= hi + CLOCK_TOLERANCE_NS for observed in offsets),
                'scrape does not share the operator wall/monotonic clock')
    return True


def worker_progress(directory, operator, timing):
    others = operator['unaffected_workers']
    require(others and len(set(others)) == len(others) and not set(others) & {operator['source'], operator['successor']},
            'invalid unaffected active Worker identities')
    by_worker, errors = defaultdict(list), defaultdict(Counter)
    for row in rows(directory / 'worker-ticks.jsonl'):
        worker = row['worker']
        usable = check_scrape_clock(row, timing, allow_outside_workload=True)
        during = (usable and timing['source_unavailable_ns'] <= row['started_monotonic_ns'] <=
                  row['ended_monotonic_ns'] <= timing['recovered_ns'])
        if 'error' in row and during:
            errors[worker][row['error']] += 1
        if worker in others and 'error' not in row:
            require(nonnegative(row['attempts']) and nonnegative(row['failures']) and row['attempts'] >= row['failures'],
                    'invalid Worker Tick counters')
            motion = row.get('motion_batches', {}).get('rows_acknowledged')
            require(motion is None or nonnegative(motion), 'invalid acknowledged motion-row counter')
            if usable:
                by_worker[worker].append([row['started_monotonic_ns'], row['ended_monotonic_ns'],
                                          row['attempts'], row['failures'], motion])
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


def verify_membership(directory, storage, *, guarded_motion_v2=False, compaction_batch_limit=None, durable_backing=False):
    layout = read(directory / 'etcd-layout.json')
    compaction = etcd_compaction.tuning(batch_limit=compaction_batch_limit)
    require(not compaction or guarded_motion_v2, 'compaction tuning requires guarded V2 storage')
    if guarded_motion_v2:
        require(layout.get('auto_compaction') == {'mode': 'periodic', 'retention_seconds': 30} and
                layout.get('quota_backend_bytes') == 6442450944, 'unexpected guarded V2 storage policy')
        etcd_compaction.check_manifest(layout, compaction)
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
        if guarded_motion_v2:
            verify_guarded_voter_launch(log, start[0], name, compaction)
        backend, wal = Path(start[0]['data-dir']), start[0]['wal-dir']
        if 'backend_mount' in storage:
            require(Path(storage['backend_mount']) in backend.parents, f'{name} backend outside recorded mount')
        if 'wal_root' in layout:
            require(wal == m['wal_dir'] and Path(wal).parent.parent == Path(layout['wal_root']), f'{name} WAL outside recorded mount')
        if durable_backing:
            require(Path(WAL) in Path(wal).parents and Path(BACKEND) in backend.parents and
                    [row['path'] for row in log if row['msg'] == 'opened backend db'] == [str(backend / 'member/snap/db')],
                    f'{name} did not open its own verified external WAL and backend paths')
            launch = next(row['args'] for row in log if row['msg'] == 'Running: ')
            for flag, path in (('--data-dir', str(backend)), ('--wal-dir', wal)):
                options = [index for index, value in enumerate(launch) if value.split('=', 1)[0] == flag]
                require(len(options) == 1 and launch[options[0]:options[0] + 2] == [flag, path],
                        f'{name} deployed with unexpected {flag} storage settings')
        members[name] = {'id': local, 'voters': mapping, 'wal_dir': wal, 'data_dir': str(backend)}
        clusters.add(cluster)
    if durable_backing:
        require(all(len({member[key] for member in members.values()}) == len(members) for key in ('wal_dir', 'data_dir')),
                'original voters must have distinct WAL and backend paths')
    ids = {m['id'] for m in members.values()}
    require(len(clusters) == 1 and len(ids) == 3 and all(set(m['voters']) == ids for m in members.values()), 'voters did not agree on membership')
    result = {'cluster_id': next(iter(clusters)), 'voters': members}
    if compaction:
        result['compaction_tuning'] = compaction
    return result


def verify_guarded_voter_launch(log, start, name, compaction=None):
    launches = [row['args'] for row in log if row['msg'] == 'Running: ']
    require(len(launches) == 1, f'{name} has no unique guarded V2 launch')
    args = launches[0]
    names = [arg.split('=', 1)[0] for arg in args]
    require(not {'--unsafe-no-fsync', '--config-file'} & set(names)
            and start.get('auto-compaction-mode') == 'periodic'
            and start.get('auto-compaction-retention') == '30s'
            and start.get('quota-backend-bytes') == 6442450944,
            f'{name} did not retain the guarded V2 durable storage policy')
    for flag, value in (('--auto-compaction-mode', 'periodic'), ('--auto-compaction-retention', '30s'),
                        ('--quota-backend-bytes', '6442450944')):
        require(names.count(flag) == 1 and args[names.index(flag):names.index(flag)+2] == [flag, value],
                f'{name} launch differs from the guarded V2 storage policy')
    try:
        etcd_compaction.check_native_launch(args, compaction or {})
    except ValueError as err:
        raise ValueError(f'{name}: {err}') from err


def voter_decimal(value):
    require(re.fullmatch('[0-9a-f]{1,16}', value) and int(value, 16) > 0, 'invalid bootstrapped voting identity')
    return str(int(value, 16))


def verify_quorum_write(write, quorum, *, after_revision=0):
    key, value, header = write['key'], write['value'], write['put']['header']
    members = quorum['member_ids']
    cluster = quorum['cluster_id']
    revision = header['revision']
    require(re.fullmatch('[0-9a-f]{32}', value) and positive(revision) and revision > after_revision and
            str(header['cluster_id']) == cluster and str(header['member_id']) == quorum['leader_id'] and
            set(write['reads']) == set(members), 'write lacks an ordered Leader acknowledgement and exact reads from the expected voters')
    return {'key': key, 'revision': revision, 'acknowledging_voter_id': str(header['member_id']),
            'reads': {url: exact_receipt(write['reads'][url], key, value, revision, cluster, member)
                      for url, member in members.items()}}


def verify_leader_fault(directory, membership, operator, timing, bot_window):
    fault = read(directory / 'leader-fault.json')
    configured = read(directory / 'etcd-layout.json')['configured_members']
    named = {member['name']: member['client'] for member in configured}
    target = fault['member']
    endpoint = fault['endpoint']
    require(len(named) == len(set(named.values())) == 3 and set(named) == set(membership['voters']) and
            target in named and named[target] == endpoint, 'fault does not identify one original voting endpoint')
    original = {url: voter_decimal(membership['voters'][name]['id']) for name, url in named.items()}
    cluster = voter_decimal(membership['cluster_id'])
    survivor_urls = tuple(url for url in original if url != endpoint)
    before, after = (quorum_result(urls, fault[phase]['statuses'], fault[phase]['health'], {})
                     for phase, urls in (('before', tuple(original)), ('after', survivor_urls)))
    require(before['cluster_id'] == cluster and before['member_ids'] == original and
            before['leader_endpoint'] == endpoint, 'fault target was not the Leader of the original voting membership')
    verify_majority(before, after, endpoint)

    original_write, fresh_write = (fault[name] for name in ('before_write', 'after_write'))
    prefix = re.fullmatch(r'(/dwe-loaded-quorum/[0-9a-f]{32})/before', original_write['key'])
    require(prefix and fresh_write['key'] == prefix[1] + '/after' and fresh_write['value'] != original_write['value'],
            'storage witnesses must use distinct values and keys in the same isolated test prefix')
    accepted = verify_quorum_write(original_write, before)
    require(set(fault['retained_reads']) == set(survivor_urls), 'retained receipt must be read through both original survivors')
    retained = {url: exact_receipt(fault['retained_reads'][url], accepted['key'], original_write['value'],
                                   accepted['revision'], cluster, original[url]) for url in survivor_urls}
    fresh = verify_quorum_write(fresh_write, after, after_revision=accepted['revision'])
    before_revisions, after_revisions = ([row['Status']['header']['revision'] for row in fault[phase]['statuses']]
                                         for phase in ('before', 'after'))
    require(all(positive(value) and value >= accepted['revision'] for value in before_revisions + after_revisions) and
            max(after_revisions) < fresh['revision'], 'voter snapshots do not bracket the retained and fresh commit revisions')

    started, complete, recovered, wall = (fault[key] for key in ('fault_started_monotonic_ns',
        'fault_completed_monotonic_ns', 'recovered_monotonic_ns', 'fault_wall_unix_ns'))
    worker_fault = timing['fault_started_ns']
    targets = read(directory / 'resource-observation.json')['targets']
    voter_targets = {row['name']: (row['endpoint'], row['pid']) for row in targets if row['role'] == 'etcd'}
    require(len(voter_targets) == sum(row['role'] == 'etcd' for row in targets) == 3 and
            {name: url for name, (url, _) in voter_targets.items()} == named and
            len({pid for _, pid in voter_targets.values() if positive(pid)}) == 3 and
            voter_targets[target] == (endpoint, fault['pid']),
            'Leader process does not match the recorded vote target')
    require(positive(fault['pid']) and fault['pid'] not in (operator['bot_pid'], operator['source_pid']) and
            type(fault['exit_code']) is int and fault['exit_code'] == -9,
            'no observed Leader SIGKILL on a process separate from the Bot and Worker')
    require(all(positive(value) for value in (started, complete, recovered, wall)) and
            operator['clock_before']['monotonic_ns'] <= started <= complete < recovered < worker_fault,
            'storage recovery was not completed before the subsequent Worker fault')
    offsets = [*timing['offset_samples_ns'], clock_offset({'monotonic_ns': complete, 'unix_ns': wall})]
    low, high = min(offsets), max(offsets)
    require(high - low <= CLOCK_TOLERANCE_NS, 'Leader fault does not share the operator wall/monotonic clock')
    bounds = [started + low - CLOCK_TOLERANCE_NS, recovered + high + CLOCK_TOLERANCE_NS]
    load_start, load_end = bot_window
    workload = MODES[operator['mode']]
    leader_slot = load_start + workload.leader_fault_seconds * 1_000_000_000
    worker_slot = load_start + workload.worker_fault_seconds * 1_000_000_000
    require(load_start <= bounds[0] <= wall <= bounds[1] <= load_end and
            started + high + CLOCK_TOLERANCE_NS >= leader_slot and
            worker_fault + high + CLOCK_TOLERANCE_NS >= worker_slot,
            'Leader fault, quorum recovery or Worker fault does not match the loaded schedule')
    if operator['mode'] == STICKY_25K_SOAK_MODE:
        slot_ns = workload.slot_seconds * 1_000_000_000
        require(bounds[0] < leader_slot + slot_ns and
                worker_fault + low - CLOCK_TOLERANCE_NS < worker_slot + slot_ns,
                'Leader or Worker fault missed its assigned load slot')
    between = worker_progress(directory, operator, {**timing, 'source_unavailable_ns': recovered,
        'recovered_ns': worker_fault, 'fault_completed_ns': recovered, 'offset_samples_ns': offsets})
    progressing = sorted(set(between['tick_workers']) & set(between['motion_workers']))
    require(progressing, 'no unaffected Worker acknowledges motion and successful ticks between the two faults')
    return {'failed_member': target, 'failed_endpoint': endpoint, 'failed_pid': fault['pid'],
            'fault_monotonic_ns': [started, complete], 'recovered_monotonic_ns': recovered,
            'recovery_upper_bound_ns': recovered - started, 'wall_bounds_unix_ns': bounds,
            'original_voters': original, 'original_cluster_id': cluster, 'successor_leader_id': after['leader_id'],
            'surviving_voters': after['member_ids'], 'before_write': accepted, 'retained_reads': retained,
            'after_write': fresh, 'progress_before_worker_fault': {
                'sample_window_monotonic_ns': [recovered, worker_fault],
                'workers': {name: between['progress_by_worker'][name] for name in progressing}}}


def optional_resources(directory, membership, timing, window, *, require_sync_voters=()):
    manifest_path = directory / 'resource-observation.json'
    if not manifest_path.exists():
        require(not require_sync_voters, 'missing external volume sync observations')
        return None
    manifest = read(manifest_path)
    require([manifest['workload_started_unix_ns'], manifest['workload_ended_unix_ns']] == window and
            manifest['marker_unix_ns'] == window[0], 'resource evidence targets a different workload interval')
    result = {'status': manifest['status'], 'errors': 0, 'voters': {}}
    sample_path = directory / 'resource-samples.jsonl'
    if not sample_path.exists():
        require(not require_sync_voters, 'missing external volume sync samples')
        require(manifest['status'] == 'unavailable' and not manifest['in_window'], 'resource sample file missing')
        return result
    series = defaultdict(list)
    disk_sync = defaultdict(list)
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
        if row['name'] in require_sync_voters:
            counts = [Decimal(samples[key]) for key in ('etcd_disk_wal_fsync_duration_seconds_count',
                                                        'etcd_disk_backend_commit_duration_seconds_count')]
            require(all(number.is_finite() and 0 <= number == number.to_integral_value() for number in counts),
                    f"{row['name']} invalid external volume sync counters")
            disk_sync[row['name']].append(tuple(int(number) for number in counts))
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
    if require_sync_voters:
        sync_results = {}
        for name in sorted(require_sync_voters):
            history = disk_sync[name]
            require(len(history) >= 2 and all(all(a <= b for a, b in zip(previous, current))
                    for previous, current in zip(history, history[1:])), f'{name} missing stable in-window sync counters')
            wal, backend = (end - start for start, end in zip(history[0], history[-1]))
            require(wal > 0 and backend > 0, f'{name} did not confirm in-window WAL sync and backend commits')
            sync_results[name] = {'samples': len(history), 'wal_fsync': wal, 'backend_commit': backend}
        result['external_volume_sync'] = sync_results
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
    require(spec['mode'] == mode and spec['lease_seconds'] == LEASE_SECONDS and spec['sticky_geometry'] is False,
            'fixture layout or membership lease does not match the selected placement arm')
    request = recovery['fixture_placement']
    timer_id = armed['nonce'] + '-placement-timer'
    due = bot_window[0] + MODES[operator['mode']].placement_timer_seconds * 1_000_000_000
    require(request == armed['fixture_placement'] and request['mode'] == mode and
            request['timer_id'] == timer_id and request['timer_at_unix_ns'] == due,
            'armed account is not bound to the original placement, timer and load window')
    source, successor, cell = (operator[key] for key in ('source', 'successor', 'cell'))
    initial_layout = {assignment['cell']: assignment for assignment in spec['assignments']}
    require(len(initial_layout) == len(spec['assignments']) == MODES[operator['mode']].workers and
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


def verify_placement_command(command, mode, sticky_motion_pages, *, guarded_motion_v2=False, leader_first=False,
                             mmo_round_recovery=False, etcd_native_kv=False, standby_leader_writes=False,
                             compaction_batch_limit=None, precise_worker_fault=False, setup_budget_seconds=None,
                             replica_query_parallelism=None, standby_cold_read_parallelism=None, guarded_backup_route=False,
                             standby_failure_probe_ms=None):
    validate_standby_failure_probe(mode, standby_failure_probe_ms, guarded_motion_v2=guarded_motion_v2)
    validate_guarded_backup_route(mode, guarded_backup_route, guarded_motion_v2=guarded_motion_v2)
    validate_replica_query_parallelism(mode, replica_query_parallelism)
    validate_standby_cold_read(mode, standby_cold_read_parallelism, guarded_motion_v2=guarded_motion_v2)
    setup_budget(mode, setup_budget_seconds)
    compaction = soak_compaction_tuning(mode, compaction_batch_limit, guarded_motion_v2=guarded_motion_v2)
    validate_precise_fault_mode(mode, precise_worker_fault, mmo_round_recovery=mmo_round_recovery)
    require(not guarded_motion_v2 or sticky_motion_pages, '--guarded-motion-v2 requires --sticky-motion-pages')
    require(not leader_first or guarded_motion_v2, '--leader-first requires --guarded-motion-v2')
    require(not mmo_round_recovery or leader_first, '--mmo-round-recovery requires --leader-first')
    expected = ['--mode', mode, '--output', '/evidence']
    if sticky_motion_pages:
        require(mode in STICKY_MODES, '--sticky-motion-pages requires a sticky recovery mode')
        expected.append('--sticky-motion-pages')
    if guarded_motion_v2:
        expected.append('--guarded-motion-v2')
    if leader_first:
        expected.append('--leader-first')
    if mmo_round_recovery:
        expected.append('--mmo-round-recovery')
    if etcd_native_kv:
        require(guarded_motion_v2, '--etcd-native-kv requires --guarded-motion-v2')
        expected.append('--etcd-native-kv')
    if standby_leader_writes:
        require(leader_first, '--standby-leader-writes requires --leader-first')
        expected.append('--standby-leader-writes')
    expected.extend(etcd_compaction.capacity_args(compaction))
    if precise_worker_fault:
        expected.append(PRECISE_WORKER_FAULT_FLAG)
    if setup_budget_seconds is not None:
        expected.extend((SETUP_BUDGET_FLAG, str(setup_budget_seconds)))
    if replica_query_parallelism is not None:
        expected.extend((REPLICA_QUERY_PARALLELISM_FLAG, str(replica_query_parallelism)))
    if standby_cold_read_parallelism is not None:
        expected.extend((STANDBY_COLD_READ_FLAG, str(standby_cold_read_parallelism)))
    if guarded_backup_route:
        expected.append(GUARDED_BACKUP_ROUTE_FLAG)
    if standby_failure_probe_ms is not None:
        expected.extend((STANDBY_FAILURE_PROBE_FLAG, str(standby_failure_probe_ms)))
    require(command.count('--mode') == 1 and command.count('--output') == 1 and
            sum(arg.split('=', 1)[0] == '--sticky-motion-pages' for arg in command) == int(sticky_motion_pages) and
            sum(arg.split('=', 1)[0] == '--guarded-motion-v2' for arg in command) == int(guarded_motion_v2) and
            sum(arg.split('=', 1)[0] == '--leader-first' for arg in command) == int(leader_first) and
            sum(arg.split('=', 1)[0] == '--mmo-round-recovery' for arg in command) == int(mmo_round_recovery) and
            sum(arg.split('=', 1)[0] == '--etcd-native-kv' for arg in command) == int(etcd_native_kv) and
            sum(arg.split('=', 1)[0] == '--standby-leader-writes' for arg in command) == int(standby_leader_writes) and
            sum(arg.split('=', 1)[0] == SOAK_COMPACTION_LIMIT_FLAG for arg in command) == int(bool(compaction)) and
            sum(arg.split('=', 1)[0] == PRECISE_WORKER_FAULT_FLAG for arg in command) == int(precise_worker_fault) and
            sum(arg.split('=', 1)[0] == SETUP_BUDGET_FLAG for arg in command) == int(setup_budget_seconds is not None) and
            sum(arg.split('=', 1)[0] == REPLICA_QUERY_PARALLELISM_FLAG for arg in command) ==
            int(replica_query_parallelism is not None) and
            sum(arg.split('=', 1)[0] == STANDBY_COLD_READ_FLAG for arg in command) ==
            int(standby_cold_read_parallelism is not None) and
            sum(arg.split('=', 1)[0] == GUARDED_BACKUP_ROUTE_FLAG for arg in command) == int(guarded_backup_route) and
            sum(arg.split('=', 1)[0] == STANDBY_FAILURE_PROBE_FLAG for arg in command) ==
            int(standby_failure_probe_ms is not None) and
            command[-len(expected):] == expected, 'recorded command does not select the expected placement arm and storage policy')


def required_metric_count(metrics, series, location):
    prefix = series + ' '
    values = [line.removeprefix(prefix) for line in metrics if line.startswith(prefix)]
    require(len(values) == 1 and re.fullmatch('[0-9]{1,20}', values[0]) is not None and int(values[0]) < 1 << 64,
            f'{location} does not expose a unique {series} counter')
    return int(values[0])


def verify_native_kv_metrics(metrics, location):
    require(required_metric_count(metrics, 'dwe_world_etcd_native_kv_enabled', location) == 1,
            f'{location} does not have native etcd KV enabled')
    observed = {operation: required_metric_count(metrics, f'dwe_world_etcd_native_kv_requests_total{{operation="{operation}"}}', location)
                for operation in ('exact_read', 'write')}
    require(all(observed.values()), f'{location} did not execute native etcd KV reads and writes')
    return observed


def verify_guarded_motion_metrics(metrics, location):
    wire = [line for line in metrics if line.startswith('dwe_world_motion_page_wire_version{')]
    require(wire == ['dwe_world_motion_page_wire_version{version="2"} 1'],
            f'{location} did not admit the guarded V2 page format')
    counters = {
        name: required_metric_count(metrics, series, location) for name, series in (
            ('guarded_batches_applied', 'dwe_world_motion_page_guard_batches_total{outcome="applied"}'),
            ('guard_reuse_full_samples', 'dwe_world_work_tick_compact_guard_reuse_total{kind="full_samples"}'),
            ('tick_velocity_committed', 'dwe_world_motion_tick_velocity_total{outcome="committed"}'),
            ('rebased_rows', 'dwe_world_work_tick_compact_guard_rebased_rows_total'),
        )
    }
    require(all(counters.values()), f'{location} did not exercise all guarded V2 paths')
    return {'wire_version': 2, **counters}


def verify_compact_motion_policy(operator, source_metrics, enabled, *, guarded_motion_v2=False):
    require(not guarded_motion_v2 or enabled, '--guarded-motion-v2 requires --sticky-motion-pages')
    if not guarded_motion_v2:
        require('successor_guarded_sample' not in operator and
                not any(line.startswith('dwe_world_motion_page_wire_version{') for line in source_metrics),
                'guarded V2 recovery evidence requires --guarded-motion-v2')
    if not enabled:
        require('compact_motion_policy' not in operator, 'compact motion evidence requires --sticky-motion-pages')
        return {}
    expected = {
        'durable_sticky_ownership': True, 'sticky_motion_pages': True, 'sticky_motion_marker_delta': True,
        'scoped_work_index': True, 'revisioned_work_index': True, 'fused_work_tick_read': False,
        'revision_hinted_work_tick_read': False, 'durable_handoff_batch': False, 'durable_target_commit': False,
        'durable_motion_ack_velocity': False, 'sticky_motion_marker_prefetch': False,
    }
    if guarded_motion_v2:
        expected.update(dict.fromkeys((
            'durable_motion_ack_velocity', 'etcd_leader_read_preference', 'sticky_motion_page_guards',
            'sticky_motion_page_wire_v2', 'sticky_motion_base_hints', 'sticky_motion_guard_reuse',
            'sticky_motion_guard_reuse_rebase', 'sticky_motion_tick_velocity', 'sticky_motion_guarded_route_hint',
        ), True))
    actual = operator.get('compact_motion_policy')
    require(isinstance(actual, dict) and actual.keys() == expected.keys() and
            all(actual[key] is value for key, value in expected.items()),
            'operator compact motion policy does not match the leased sticky fixture')
    marker = {}
    for name in ('attempted_reads', 'proved_reads', 'fallback_reads'):
        prefix = f'dwe_world_work_tick_marker_delta_total{{kind="{name}"}} '
        found = [line.removeprefix(prefix) for line in source_metrics if line.startswith(prefix)]
        require(len(found) == 1 and re.fullmatch('[0-9]{1,20}', found[0]) is not None,
                f'source does not expose a unique marker delta {name} counter')
        marker[name] = int(found[0])
    require(0 < marker['proved_reads'] <= marker['attempted_reads'] < 1 << 64 and
            marker['proved_reads'] + marker['fallback_reads'] <= marker['attempted_reads'],
            'source did not prove marker delta reads before the fault or its counters disagree')
    verified = {'configuration': actual, 'source_marker_delta_at_permit': marker}
    if guarded_motion_v2:
        verified['source_guarded_motion_at_permit'] = verify_guarded_motion_metrics(source_metrics, 'source')
    return verified


def verify_worker_identity(metrics, recovery, role):
    identity = 'source_before' if role == 'source' else 'successor_after'
    values = [line for line in metrics if line.startswith('dwe_world_worker_info{')]
    labels = {'world': recovery['world'], 'space': recovery['space'], 'node': recovery[role],
              'cell': recovery['cell'], 'incarnation': recovery[identity]['incarnation']}
    escape = str.maketrans({'\\': '\\\\', '"': '\\"', '\n': '\\n'})
    require(all(isinstance(value, str) for value in labels.values()), 'invalid Worker identity labels')
    selector = ','.join(f'{key}="{value.translate(escape)}"' for key, value in labels.items())
    require(values == [f'dwe_world_worker_info{{{selector}}} 1'],
            f'{role} metrics did not belong to the armed Worker incarnation')


def verify_guarded_successor(directory, operator, recovery, timing, *, expected_real_entities=None, etcd_native_kv=False):
    sample = operator['successor_guarded_sample']
    started, ended = sample['started_ns'], sample['ended_ns']
    require(positive(started) and positive(ended) and
            timing['recovery_process_exited_ns'] <= operator['timer_observed_monotonic_ns'] <=
            started <= ended <= timing['bot_exited_ns'], 'guarded successor sample is outside the recovered workload')
    metrics = (directory / 'successor-after-recovery.prom').read_text().splitlines()
    verify_worker_identity(metrics, recovery, 'successor')
    proof = {'sample_monotonic_ns': [started, ended], **verify_guarded_motion_metrics(metrics, 'successor')}
    if expected_real_entities is not None:
        recovered = required_metric_count(metrics, 'dwe_world_real_entities', 'successor')
        require(recovered == expected_real_entities, 'successor real-entity count differs from the source at the fault')
        proof['real_entities'] = recovered
    if etcd_native_kv:
        proof['native_kv_requests'] = verify_native_kv_metrics(metrics, 'successor')
    return proof


def verify_standby_worker_configs(directory, parallelism):
    document = read(directory / STANDBY_COLD_READ_CONFIGS)
    require(document.keys() == {'shared', 'standby'}, 'missing both staged Worker configurations')
    shared, standby = document['shared'], document['standby']
    expected = shared['settings']
    require(all(row.keys() == {'path', 'settings'} for row in (shared, standby)) and
            STANDBY_COLD_READ_FIELD not in expected and
            type(standby['settings'].get(STANDBY_COLD_READ_FIELD)) is int and
            standby['settings'] == expected | {STANDBY_COLD_READ_FIELD: parallelism},
            'standby config must differ only in cold-read parallelism')
    common = Path(shared['path'])
    require(common.is_absolute() and common.name == 'mesh.json' and
            standby['path'] == str(common.with_name('standby-mesh.json')),
            'standby actual mesh path must be distinct and scoped to the fixture')
    for key in ('secret', 'client_token', 'admin_token'):
        require(key not in expected or expected[key] == '[REDACTED]', 'archived mesh config includes credential data')
    return str(common), standby['path']


def verify_worker_commands(directory, operator, recovery, leader_fault, *, standby_writes, cold_read=None):
    worker_commands = read(directory / 'worker-commands.json')
    source, successor = operator['source'], operator['successor']
    nodes = {source, successor, *operator['unaffected_workers']}
    require(set(worker_commands) == nodes, 'worker commands do not cover the fixture Workers')
    configs = verify_standby_worker_configs(directory, cold_read) if cold_read is not None else None
    first = next(iter(worker_commands.values()))
    roles = ('-mesh', '-node', '-listen', '-advertise', '-ops-listen', '-store')
    for node, args in worker_commands.items():
        prefer = ['-etcd-leader-write-preference'] if standby_writes and node == successor else []
        require(isinstance(args, list) and len(args) == 13 + len(prefer) and args[0] == '/fixture/bin/worldd' and
                tuple(args[1:13:2]) == roles and args[13:] == prefer and
                all(isinstance(arg, str) and arg and not arg.startswith('-') for arg in args[2:13:2]),
                'only the standby Worker may request Leader write preference')
        config, named, listen, advertise, _, stores = args[2:13:2]
        endpoint = recovery['endpoints'][('source' if node == source else 'successor')] if node in (source, successor) else advertise
        require(named == node and advertise == f'http://{listen}' and advertise == endpoint and
                len(stores.split(',')) == 3 and set(stores.split(',')) == set(leader_fault['original_voters']),
                'worker commands do not bind the original Workers and voting endpoints')
        mesh = configs[node == successor] if configs else first[2]
        require((config, stores) == (mesh, first[12]), 'worker commands changed the staged config or shared voting endpoints')


def verify_standby_write_preference(directory, operator, recovery, timing, leader_fault, source_metrics, *, cold_read=None):
    verify_worker_commands(directory, operator, recovery, leader_fault, standby_writes=True, cold_read=cold_read)
    enabled = 'dwe_world_etcd_leader_write_preference_enabled'
    active = 'dwe_world_etcd_leader_write_hint_active'
    acknowledgements = 'dwe_world_etcd_leader_preferred_write_acks_total'
    require(not any(line.startswith((enabled + ' ', active + ' ', acknowledgements + ' ')) for line in source_metrics),
            'the source Worker also used Leader write preference')
    samples = operator['standby_preference_samples']
    require(set(samples) == {'before', 'after'}, 'missing standby preference sample bounds')
    evidence = {}
    for phase in ('before', 'after'):
        sample = samples[phase]
        started, ended = sample['started_ns'], sample['ended_ns']
        lower, upper = ((leader_fault['recovered_monotonic_ns'], timing['fault_started_ns']) if phase == 'before' else
                        (timing['recovery_process_exited_ns'], operator['timer_observed_monotonic_ns']))
        require(positive(started) and positive(ended) and lower <= started <= ended <= upper,
                f'standby preference sample {phase} is outside its recovery phase')
        metrics = (directory / f'standby-writes-{phase}.prom').read_text().splitlines()
        verify_worker_identity(metrics, recovery, 'successor')
        location = f'standby {phase}'
        require(required_metric_count(metrics, enabled, location) == 1 and
                required_metric_count(metrics, active, location) == 1,
                f'{location} did not have an active Leader write hint')
        evidence[phase] = {'sample_monotonic_ns': [started, ended],
                           'preferred_write_acks': required_metric_count(metrics, acknowledgements, location)}
    delta = evidence['after']['preferred_write_acks'] - evidence['before']['preferred_write_acks']
    require(delta > 0, 'no Leader-preferred write acknowledgements were observed across recovery')
    return {**evidence, 'preferred_write_ack_delta': delta}



def verify_cold_read_offer(directory, build, operator, parallelism, *, guarded_motion_v2):
    validate_standby_cold_read(operator['mode'], parallelism, guarded_motion_v2=guarded_motion_v2)
    artifacts = (directory / STANDBY_COLD_READ_CONFIGS, directory / STANDBY_COLD_READ_BEFORE)
    if parallelism is None:
        require(STANDBY_COLD_READ_FIELD not in build and STANDBY_COLD_READ_FIELD not in operator and
                'standby_cold_before_sample' not in operator and not any(path.is_file() for path in artifacts),
                'standby cold-read evidence requires the explicit fixture option')
        return
    require(all(type(evidence.get(STANDBY_COLD_READ_FIELD)) is int and evidence[STANDBY_COLD_READ_FIELD] == parallelism
                for evidence in (build, operator)), 'standby cold-read value differs between build, fixture and verifier')
    digest = build.get('fixture_sha256', {}).get('worker_cadence.py', '')
    require(isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest),
            'standby cold-read evidence requires the staged Worker metric sampler')


def verify_cold_read_samples(directory, operator, recovery, timing, leader_fault, window, parallelism, *, standby_writes):
    if not standby_writes:
        verify_worker_commands(directory, operator, recovery, leader_fault, standby_writes=False, cold_read=parallelism)
    source_metrics = (directory / 'source-at-permit.prom').read_text().splitlines()
    require(not any(line.startswith((STANDBY_COLD_READ_GAUGE + ' ', STANDBY_COLD_READ_BATCHES + ' '))
                    for line in source_metrics), 'the source Worker also emitted standby cold-read metrics')
    evidence = {}
    for phase, name, sample, lower, upper in (
        ('before', STANDBY_COLD_READ_BEFORE, operator['standby_cold_before_sample'],
         leader_fault['recovered_monotonic_ns'], timing['fault_started_ns']),
        ('after', 'successor-after-recovery.prom', operator['successor_guarded_sample'],
         timing['recovery_process_exited_ns'], timing['bot_exited_ns']),
    ):
        started, ended = sample['started_ns'], sample['ended_ns']
        require(positive(started) and positive(ended) and lower <= started <= ended <= upper,
                f'standby cold-read sample {phase} is outside its recovery phase')
        metrics = (directory / name).read_text().splitlines()
        verify_worker_identity(metrics, recovery, 'successor')
        require(required_metric_count(metrics, STANDBY_COLD_READ_GAUGE, phase) == parallelism,
                f'standby {phase} has a different cold-read parallelism')
        evidence[phase] = {'sample_monotonic_ns': [started, ended],
                           'batches': required_metric_count(metrics, STANDBY_COLD_READ_BATCHES, phase)}
    require(evidence['before']['batches'] == 0 < evidence['after']['batches'],
            'activated standby did not acknowledge parallel cold-read batches from a zero baseline')

    active = {worker: 0 for worker in [operator['source'], *operator['unaffected_workers']]}
    successor = operator['successor']
    last_batch, before_samples, activated_samples = 0, 0, 0
    for row in rows(directory / 'worker-ticks.jsonl'):
        if 'error' in row or not window[0] <= row['started_unix_ns'] <= row['ended_unix_ns'] <= window[1]:
            continue
        check_scrape_clock(row, timing)
        node = row['worker']
        if node in active:
            require(STANDBY_COLD_READ_FIELD not in row, f'{node} also emitted standby cold-read metrics')
            active[node] += 1
        else:
            values = row.get(STANDBY_COLD_READ_FIELD)
            require(node == successor and isinstance(values, dict) and values.keys() == {'configured', 'batches'} and
                    type(values['configured']) is int and values['configured'] == parallelism and
                    type(values['batches']) is int and values['batches'] >= last_batch,
                    'unexpected or invalid standby cold-read series')
            last_batch = values['batches']
            if row['ended_monotonic_ns'] <= timing['fault_started_ns']:
                require(last_batch == 0, 'standby acknowledged parallel cold reads before the Worker fault')
                before_samples += 1
            if row['started_monotonic_ns'] >= evidence['after']['sample_monotonic_ns'][1]:
                require(last_batch >= evidence['after']['batches'], 'standby scrape conflicts with the recovered snapshot')
            if row['started_monotonic_ns'] >= timing['recovered_ns'] and last_batch > 0:
                activated_samples += 1
    require(all(active.values()) and before_samples and activated_samples,
            'cold-read evidence must cover every primary and the recovered standby')
    return {'configured': parallelism, **evidence, 'acknowledged_parallel_batches': evidence['after']['batches'],
            'primary_samples_without_opt_in': active, 'passive_standby_samples': before_samples,
            'activated_standby_samples': activated_samples}

def verify_guarded_backup_offer(directory, build, operator, bot, enabled, *, guarded_motion_v2):
    validate_guarded_backup_route(operator['mode'], enabled, guarded_motion_v2=guarded_motion_v2)
    present = (directory / GUARDED_BACKUP_ROUTE_EVIDENCE).is_file()
    acknowledgements = bot.get(GUARDED_BACKUP_ACKS, 0)
    chosen = (build, operator)
    if enabled:
        require(present and all(evidence.get(GUARDED_BACKUP_ROUTE_FIELD) is True for evidence in chosen),
                'guarded backup route does not match the staged and observed opt-in')
        inputs = bot['workload']['operations'].get('input', {})
        successful = inputs.get('attempts', 0) - inputs.get('errors', 0)
        require(type(acknowledgements) is int and 0 < acknowledgements <= successful,
                'Bot did not report a positive guarded backup route count within successful inputs')
    else:
        require(not present and all(GUARDED_BACKUP_ROUTE_FIELD not in evidence for evidence in chosen) and
                type(acknowledgements) is int and acknowledgements == 0,
                'guarded backup route evidence requires the explicit fixture option')
    return acknowledgements


def verify_guarded_backup_bindings(directory, operator, recovery, bot, acknowledgements):
    evidence = read(directory / GUARDED_BACKUP_ROUTE_EVIDENCE)
    source, standby = operator['source'], operator['successor']
    nodes = [f"node-{index}" for index in range(MODES[operator['mode']].workers)]
    commands = read(directory / 'worker-commands.json')
    shared = Path(commands[source][2])
    gateway, offered = (evidence[role] for role in ('gateway', 'bot'))
    regular = [commands[node][8] for node in nodes]
    successor_url = recovery['endpoints']['successor']
    require(evidence.keys() == {'version', 'gateway', 'bot', 'service_meshes', GUARDED_INPUT_ENDPOINTS} and
            type(evidence['version']) is int and evidence['version'] == 1 and
            shared.is_absolute() and shared.name == 'mesh.json' and
            gateway == {'binary': '/fixture/bin/gatewayd', 'mesh': str(shared), 'ingress': regular} and
            offered == {'binary': '/fixture/bin/bot', 'mesh': str(shared.with_name('bot-mesh.json')), 'ingress': regular},
            'guarded backup route must use a distinct Bot config and unchanged normal ingress')
    service_paths = {argv[2] for argv in commands.values()} | {str(shared)}
    require(evidence['service_meshes'] == dict.fromkeys(service_paths) and offered['mesh'] not in service_paths,
            'guarded backup endpoints were also configured on a Worker or Gateway')
    require(set(commands) == {*nodes, standby} and len(set(regular)) == len(nodes) and
            type(bot.get('ingress_endpoints')) is int and bot['ingress_endpoints'] == len(nodes) and
            successor_url not in regular and commands[standby][8] == successor_url and
            evidence[GUARDED_INPUT_ENDPOINTS] == [successor_url],
            'guarded input allowlist does not identify only the armed standby outside normal ingress')
    return {'endpoint': successor_url, 'normal_ingress_endpoints': len(regular), 'acknowledged': acknowledgements}


def verify_standby_failure_probe_offer(directory, build, operator, milliseconds, *, guarded_motion_v2):
    validate_standby_failure_probe(operator['mode'], milliseconds, guarded_motion_v2=guarded_motion_v2)
    baseline = (directory / STANDBY_FAILURE_PROBE_BEFORE).is_file()
    if milliseconds is None:
        require(not baseline and STANDBY_FAILURE_PROBE_FIELD not in build and
                not {STANDBY_FAILURE_PROBE_FIELD, 'standby_failure_probe_config', 'standby_failure_probe_before_sample'} &
                operator.keys(), 'standby failure-probe evidence requires the explicit fixture option')
        return
    require(baseline and all(type(record.get(STANDBY_FAILURE_PROBE_FIELD)) is int and
                             record[STANDBY_FAILURE_PROBE_FIELD] == milliseconds for record in (build, operator)),
            'standby failure-probe grace differs between build, fixture and verifier')


def verify_standby_failure_probe_samples(directory, operator, recovery, timing, leader_fault, milliseconds):
    commands = read(directory / 'worker-commands.json')
    grace_ns = milliseconds * NS_PER_MS
    source, standby = operator['source'], operator['successor']
    configured = operator['standby_failure_probe_config']
    require(configured == {'shared': {'path': commands[source][2], 'grace_ns': grace_ns},
                           'standby': {'path': commands[standby][2], 'grace_ns': grace_ns}} and
            all(type(record['grace_ns']) is int for record in configured.values()),
            'standby failure-probe grace does not match the launched shared and standby mesh')
    expected_grace = Decimal(milliseconds) / 1000
    proof = {}
    intervals = (
        ('before', STANDBY_FAILURE_PROBE_BEFORE, operator['standby_failure_probe_before_sample'],
         leader_fault['recovered_monotonic_ns'], timing['fault_started_ns']),
        ('after', 'successor-after-recovery.prom', operator['successor_guarded_sample'],
         timing['recovery_process_exited_ns'], timing['bot_exited_ns']),
    )
    for phase, file, sample, lower, upper in intervals:
        started, ended = sample['started_ns'], sample['ended_ns']
        require(positive(started) and positive(ended) and lower <= started <= ended <= upper,
                f'standby failure-probe sample {phase} is outside its recovery phase')
        metrics = (directory / file).read_text().splitlines()
        verify_worker_identity(metrics, recovery, 'successor')
        prefix = STANDBY_FAILURE_PROBE_GAUGE + ' '
        values = [line.removeprefix(prefix) for line in metrics if line.startswith(prefix)]
        require(len(values) == 1 and re.fullmatch(r'[0-9]+(?:\.[0-9]+)?', values[0]) and
                Decimal(values[0]) == expected_grace, f'standby {phase} has a different failure-probe grace')
        proof[phase] = {'sample_monotonic_ns': [started, ended],
                        'early_fences': required_metric_count(metrics, STANDBY_EARLY_FENCE_COUNTER, phase)}
    require(proof['before']['early_fences'] == 0 and proof['after']['early_fences'] == 1,
            'standby did not record exactly one early fence after the source fault')
    return {'configured_ms': milliseconds, **proof, 'early_fence_delta': 1}


def evidence_digests(directory, members, placement=False, *, guarded_motion_v2=False, leader_first=False,
                     btrfs_nocow=False, standby_leader_writes=False, durable_backing=False, standby_cold_read=False,
                     guarded_backup_route=False, standby_failure_probe=False):
    required = ('storage-layout.json', 'operator.json', 'fixture.exit', 'bot-report.json', 'bot-schedule.json',
                'source-at-permit.prom', 'worker-ticks.jsonl', 'etcd-layout.json', 'recovery/recovery.json',
                'recovery/client-probes.jsonl', 'recovery/armed.json', 'recovery/fault-request',
                'recovery/fault-permit.json', 'recovery/fault-applied')
    if placement or btrfs_nocow:
        required += ('command.json',)
    if guarded_motion_v2:
        required += ('successor-after-recovery.prom',)
    if leader_first:
        required += ('leader-fault.json', 'resource-observation.json')
    if standby_leader_writes or standby_cold_read or guarded_backup_route or standby_failure_probe:
        required += ('worker-commands.json',)
    if standby_leader_writes:
        required += ('standby-writes-before.prom', 'standby-writes-after.prom')
    if standby_cold_read:
        required += (STANDBY_COLD_READ_BEFORE, STANDBY_COLD_READ_CONFIGS)
    if guarded_backup_route:
        required += (GUARDED_BACKUP_ROUTE_EVIDENCE,)
    if standby_failure_probe:
        required += (STANDBY_FAILURE_PROBE_BEFORE,)
    if durable_backing:
        required += (durable_volumes.JOURNAL, durable_volumes.CLEANUP, 'resource-samples.jsonl')
    optional = ('build.json', 'binary-sha256.json', 'resource-observation.json', 'resource-samples.jsonl',
                GATEWAY_MAJORITY_FILE)
    names = (*required, *(f'etcd-{member}.log' for member in members),
             *(name for name in optional if name not in required and (directory / name).is_file()))
    return {name: sha256(directory / name) for name in sorted(names)}


def verify_placement_workload(mode, config, workers):
    workload = MODES[mode]
    expected = {
        'entities_spawned': workload.entities, 'world_nodes': workload.workers,
        'movers': workload.movers, 'observers': workload.observers,
        'round_interval_ns': workload.slot_seconds * 1_000_000_000,
        'duration_requested_ns': workload.duration_seconds * 1_000_000_000,
        'seed': SEED, 'tick_interval_ns': 1_000_000_000 // TICK_HZ,
        'parallelism': workload.parallelism, 'distribution': workload.distribution,
    }
    require(config == expected and workers['proof'] != 'bot_overlap_only',
            'placement arm did not use the fixed live MMO offer')


def verify_nocow_command(command, build, storage):
    require(command[:2] == ['docker', 'run'] and all(command.count(flag) == 1 for flag in ('--network', '--name', '--label')) and
            command[command.index('--network') + 1] == 'none' and command.count(NOCOW_ENTRYPOINT) == 1 and
            build['images']['python'] in command, 'NOCOW recovery must use the isolated fixture and initializer')
    require(build.get('mount_initializer_sha256') == hashlib.sha256(MOUNTS.encode()).hexdigest(),
            'NOCOW recovery has a different mount initializer')
    token = command[command.index('--name') + 1]
    mounts = [command[i + 1] for i, item in enumerate(command[:-1]) if item == '--mount']
    require(re.fullmatch('dwe-loaded-recovery-[0-9a-f]{32}', token) and command[command.index('--label') + 1] == f'{OWNER}={token}' and
            storage['wal_mount'] == WAL and storage['backend_mount'] == BACKEND and
            mounts.count(mount('volume', token + '-wal', WAL, 'volume-nocopy')) == 1 and
            mounts.count(mount('volume', token + '-data', BACKEND, 'volume-nocopy')) == 1,
            'NOCOW recovery requires freshly owned and separately mounted volumes')


def verify_replica_query_offer(build, operator, parallelism):
    field = REPLICA_QUERY_PARALLELISM_FIELD
    validate_replica_query_parallelism(operator['mode'], parallelism)
    if parallelism is None:
        require(field not in build and field not in operator,
                'replica query parallelism evidence requires the explicit fixture option')
        return
    require(all(type(evidence.get(field)) is int and evidence[field] == parallelism for evidence in (build, operator)),
            'replica query parallelism differs between the build, fixture config and verifier')
    parser_digest = build.get('fixture_sha256', {}).get('worker_cadence.py', '')
    require(isinstance(parser_digest, str) and re.fullmatch('[0-9a-f]{64}', parser_digest),
            'replica query parallelism requires the archived Worker metric sampler identity')


def verify_replica_query_samples(captures, operator, timing, window, parallelism):
    active = {worker: 0 for worker in [operator['source'], *operator['unaffected_workers']]}
    standby, standby_samples = operator['successor'], 0
    for row in captures:
        if not window[0] <= row['started_unix_ns'] <= row['ended_unix_ns'] <= window[1] or 'error' in row:
            continue
        check_scrape_clock(row, timing)
        worker = row['worker']
        gauge = row.get(REPLICA_QUERY_PARALLELISM_FIELD)
        value = gauge.get('configured') if isinstance(gauge, dict) else None
        require((worker in active or worker == standby) and type(value) is int and value == parallelism,
                f'{worker} formal sample lacks the selected replica query parallelism')
        if worker in active and row['ended_monotonic_ns'] < timing['fault_started_ns']:
            active[worker] += 1
        if worker == standby and row['started_monotonic_ns'] >= timing['recovered_ns']:
            standby_samples += 1
    require(all(active.values()) and standby_samples > 0,
            'replica query parallelism must be observed on all original Workers and the recovered standby')
    return {'configured': parallelism, 'active_samples_before_worker_fault': active,
            'standby_samples_after_recovery': standby_samples}


def verify_durable_volumes(directory, build, operator, storage, root):
    field = durable_volumes.FIELD
    if root is None:
        require(field not in build and durable_volumes.RUNTIME not in storage and
                not any((directory / name).exists() for name in (durable_volumes.JOURNAL, durable_volumes.CLEANUP)),
                'external mount evidence requires the explicit durable volume root')
        return None
    parser_digest = build.get('fixture_sha256', {}).get('loaded_durable_volumes.py', '')
    require(build.get(field) == root and isinstance(parser_digest, str) and re.fullmatch('[0-9a-f]{64}', parser_digest),
            'durable volume root or mount capture script does not match the archived build')
    command = read(directory / 'command.json')
    require(command[:2] == ['docker', 'run'] and
            all(command.count(flag) == 1 for flag in ('--name', '--label', '--network', '--entrypoint')) and
            command[command.index('--network') + 1] == 'none' and
            command[command.index('--entrypoint'):command.index('--entrypoint') + 6] ==
            ['--entrypoint', '/bin/sh', build['images']['python'], '-ec', DURABLE_ENTRYPOINT, 'loaded-recovery'],
            'durable volume recovery did not use the isolated Linux mount capture entrypoint')
    token = command[command.index('--name') + 1]
    owner = f'{OWNER}={token}'
    require(re.fullmatch('dwe-loaded-recovery-[0-9a-f]{32}', token) and command[command.index('--label') + 1] == owner,
            'unexpected durable volume owner')
    mounts = [command[index + 1] for index, argument in enumerate(command[:-1]) if argument == '--mount']
    require(storage['wal_mount'] == WAL and storage['backend_mount'] == BACKEND and
            storage['wal_fs'] == storage['backend_fs'] == 'ext4' and all(
                mounts.count(mount('volume', token + '-' + kind, target, 'volume-nocopy')) == 1
                for target, kind in durable_volumes.TARGETS), 'durable volume fixture did not use both owned ext4 volumes')
    return durable_volumes.verify_backing(read(directory / durable_volumes.JOURNAL),
                                         read(directory / durable_volumes.CLEANUP),
                                         storage[durable_volumes.RUNTIME], root, token, owner, operator['boot_id'])


def verify_case(directory, build, *, sticky_motion_pages=False, guarded_motion_v2=False, leader_first=False,
                mmo_round_recovery=False, btrfs_nocow=False, etcd_native_kv=False, standby_leader_writes=False,
                compaction_batch_limit=None, precise_worker_fault=False, setup_budget_seconds=None,
                replica_query_parallelism=None, durable_volume_root=None, standby_cold_read_parallelism=None,
                guarded_backup_route=False, standby_failure_probe_ms=None):
    operator = read(directory / 'operator.json')
    require(operator['mode'] == directory.name, 'operator evidence belongs to a different mode')
    verify_setup_offer(build, operator, setup_budget_seconds)
    verify_standby_failure_probe_offer(directory, build, operator, standby_failure_probe_ms, guarded_motion_v2=guarded_motion_v2)
    verify_replica_query_offer(build, operator, replica_query_parallelism)
    verify_cold_read_offer(directory, build, operator, standby_cold_read_parallelism, guarded_motion_v2=guarded_motion_v2)
    volume_root = durable_volumes.volume_root(operator['mode'], durable_volume_root, btrfs_nocow=btrfs_nocow)
    soak_compaction_tuning(operator['mode'], compaction_batch_limit, guarded_motion_v2=guarded_motion_v2)
    validate_precise_fault_mode(operator['mode'], precise_worker_fault, mmo_round_recovery=mmo_round_recovery)
    require(operator.get('precise_worker_fault', False) is precise_worker_fault and
            ('worker_fault_timing' in operator) == precise_worker_fault,
            'operator used a different Worker fault timing policy')
    require(operator['mode'] != STICKY_25K_SOAK_MODE or mmo_round_recovery,
            'the soak mode requires two-fault MMO round recovery evidence')
    require(not sticky_motion_pages or operator['mode'] in STICKY_MODES,
            '--sticky-motion-pages requires a sticky recovery mode')
    require(not guarded_motion_v2 or sticky_motion_pages, '--guarded-motion-v2 requires --sticky-motion-pages')
    require(not leader_first or guarded_motion_v2, '--leader-first requires --guarded-motion-v2')
    require(not mmo_round_recovery or leader_first, '--mmo-round-recovery requires --leader-first')
    require(not etcd_native_kv or guarded_motion_v2, '--etcd-native-kv requires --guarded-motion-v2')
    require(not standby_leader_writes or leader_first, '--standby-leader-writes requires --leader-first')
    require(operator.get('standby_leader_writes', False) is standby_leader_writes and
            ('standby_preference_samples' in operator) == standby_leader_writes,
            'operator used a different standby write preference')
    require(operator.get('etcd_native_kv', False) is etcd_native_kv, 'operator used a different etcd transport')
    if etcd_native_kv:
        worldd = [command for command in build['build']['commands'] if command[-1] == './cmd/worldd']
        require(len(worldd) == 1 and all(worldd[0].count(flag) == 1 for flag in NATIVE_WORLD_BUILD),
                'World Worker does not identify the pinned native etcd build')
    require(not leader_first or 'etcdctl' in build['sha256'], 'missing pinned etcdctl build identity for the Leader fault')
    require((directory / 'leader-fault.json').is_file() == leader_first,
            'Leader fault evidence must be present only with --leader-first')
    majority_receipts = directory / GATEWAY_MAJORITY_FILE
    majority_proof_required = leader_first and 'loaded_gateway_majority.py' in build.get('fixture_sha256', {})
    require(not majority_proof_required or majority_receipts.is_file(), 'expected original-voter Gateway receipts')
    require(leader_first or not majority_receipts.is_file(), 'Gateway majority receipts require Leader fault evidence')
    exit_code = (directory / 'fixture.exit').read_text().strip()
    if exit_code != '0' or operator['status'] != 'passed':
        raise ValueError(f'fixture did not pass (exit {exit_code}, recovery exit {operator.get("recovery_exit_code")}); '
                         'inspect fixture.log and recovery/recovery.json')
    storage = read(directory / 'storage-layout.json')
    require(storage['system'] == 'Linux' and storage['kernel'] and
            storage['backend_fs'] not in ('', 'tmpfs') and storage['wal_fs'] not in ('', 'tmpfs'),
            'missing Linux kernel identity or ordinary storage mounts')
    check_nocow_mounts(storage, btrfs_nocow)
    external_storage = verify_durable_volumes(directory, build, operator, storage, volume_root)
    if btrfs_nocow:
        verify_nocow_command(read(directory / 'command.json'), build, storage)
    if 'boot_id' in storage:
        require(storage['boot_id'] == operator['boot_id'], 'storage evidence was recorded in a different boot')
    raw_bot = read(directory / 'bot-report.json')
    backup_acknowledgements = verify_guarded_backup_offer(directory, build, operator, raw_bot, guarded_backup_route,
                                                         guarded_motion_v2=guarded_motion_v2)
    verify_fixture_platform(directory, build, raw_bot)
    bot = verify_bot(raw_bot, build, operator, read(directory / 'bot-schedule.json'),
                     mmo_round_recovery=mmo_round_recovery)
    setup = {}
    if setup_budget_seconds is not None:
        setup['setup_wait'] = verify_setup_wait(operator, bot['window_unix_ns'], setup_budget_seconds)
    evidence = directory / 'recovery'
    recovery = read(evidence / 'recovery.json')
    require(recovery['status'] == 'passed' and operator['recovery_exit_code'] == 0 and
            recovery['source'] == operator['source'] and recovery['successor'] == operator['successor'] and
            recovery['source'] != recovery['successor'], 'stock session recovery acceptance did not pass for the faulted Worker')
    gateway_proof = {}
    if 'evidence_version' in recovery:
        gateway_proof['gateway_evidence'] = verify_gateway_run(evidence)
    require(not majority_receipts.is_file() or 'gateway_evidence' in gateway_proof,
            'Gateway majority receipts require full original session evidence')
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
    timing = verify_clock(operator, timeline, client, bot['window_unix_ns'], setup_wait=setup.get('setup_wait'))
    snapshots = verify_snapshots(recovery, nonce)
    fence = verify_fence(operator, snapshots)
    metrics = (directory / 'source-at-permit.prom').read_text().splitlines()
    source_real = [int(line.split()[1]) for line in metrics if line.startswith('dwe_world_real_entities ')]
    minimum_source_reals = MODES[operator['mode']].minimum_source_reals
    require(len(source_real) == 1 and source_real[0] == operator['source_real_entities_at_fault'] and
            source_real[0] >= minimum_source_reals, f'source scrape did not prove {minimum_source_reals} real entities')
    verify_worker_identity(metrics, recovery, 'source')
    compact = verify_compact_motion_policy(operator, metrics, sticky_motion_pages, guarded_motion_v2=guarded_motion_v2)
    limit = recovery['allowed_client_recovery_ms']
    require(limit is None or durations['client_recovery_upper_bound_ns'] <= limit * NS_PER_MS, 'raw recovery duration exceeds its gate')
    workers = worker_progress(directory, operator, timing)
    placement = {}
    if operator['mode'] in PLACEMENT_MODES:
        command = read(directory / 'command.json')
        verify_placement_command(command, operator['mode'], sticky_motion_pages,
                                 guarded_motion_v2=guarded_motion_v2, leader_first=leader_first,
                                 mmo_round_recovery=mmo_round_recovery, etcd_native_kv=etcd_native_kv,
                                 standby_leader_writes=standby_leader_writes,
                                 compaction_batch_limit=compaction_batch_limit, precise_worker_fault=precise_worker_fault,
                                 setup_budget_seconds=setup_budget_seconds,
                                 replica_query_parallelism=replica_query_parallelism,
                                 standby_cold_read_parallelism=standby_cold_read_parallelism,
                                 guarded_backup_route=guarded_backup_route, standby_failure_probe_ms=standby_failure_probe_ms)
        verify_placement_workload(operator['mode'], bot['config'], workers)
        placement['placement'] = verify_placement(operator, recovery, armed, operator['timer_evidence'],
                                                   timing, bot['window_unix_ns'])
        if compact:
            placement['compact_motion'] = compact
        if guarded_motion_v2:
            expected_reals = source_real[0] if operator['mode'] in (STICKY_25K_MODE, STICKY_25K_SOAK_MODE) else None
            compact['successor_guarded_motion_after_recovery'] = verify_guarded_successor(
                directory, operator, recovery, timing, expected_real_entities=expected_reals, etcd_native_kv=etcd_native_kv)
            if etcd_native_kv:
                compact['source_native_kv_at_permit'] = verify_native_kv_metrics(metrics, 'source')
    membership = verify_membership(directory, storage, guarded_motion_v2=guarded_motion_v2,
                                  compaction_batch_limit=compaction_batch_limit, durable_backing=external_storage is not None)
    if leader_first:
        placement['leader_fault'] = verify_leader_fault(directory, membership, operator, timing, bot['window_unix_ns'])
        if precise_worker_fault:
            placement['precise_worker_fault'] = verify_precise_worker_fault(
                operator, permission, timing, bot['window_unix_ns'], placement['leader_fault'])
        if majority_receipts.is_file():
            window_end_ns = bot['window_unix_ns'][1] - max(timing['offset_samples_ns']) - CLOCK_TOLERANCE_NS
            gateway_proof['original_majority_receipts'] = verify_gateway_majority(
                read_json(majority_receipts, 'Gateway majority receipts'), recovery, nonce, placement['leader_fault'],
                bot_exit_ns=min(window_end_ns, operator['bot_exited_monotonic_ns']))
        if operator['mode'] == STICKY_25K_SOAK_MODE:
            require(observation['raw_samples'][0]['end_ns'] < placement['leader_fault']['fault_monotonic_ns'][0],
                    'the original Gateway session was not observed before the Leader fault')
        if standby_leader_writes:
            placement['standby_write_preference'] = verify_standby_write_preference(
                directory, operator, recovery, timing, placement['leader_fault'], metrics,
                cold_read=standby_cold_read_parallelism)
        if standby_cold_read_parallelism is not None:
            placement[STANDBY_COLD_READ_FIELD] = verify_cold_read_samples(
                directory, operator, recovery, timing, placement['leader_fault'], bot['window_unix_ns'],
                standby_cold_read_parallelism, standby_writes=standby_leader_writes)
        if guarded_backup_route:
            if not standby_leader_writes and standby_cold_read_parallelism is None:
                verify_worker_commands(directory, operator, recovery, placement['leader_fault'], standby_writes=False)
            placement[GUARDED_BACKUP_ROUTE_FIELD] = verify_guarded_backup_bindings(
                directory, operator, recovery, raw_bot, backup_acknowledgements)
        if standby_failure_probe_ms is not None:
            verify_worker_commands(directory, operator, recovery, placement['leader_fault'],
                                   standby_writes=standby_leader_writes, cold_read=standby_cold_read_parallelism)
            placement[STANDBY_FAILURE_PROBE_FIELD] = verify_standby_failure_probe_samples(
                directory, operator, recovery, timing, placement['leader_fault'], standby_failure_probe_ms)
    if replica_query_parallelism is not None:
        metric = 'dwe_world_replica_query_parallelism'
        successor_metrics = (directory / 'successor-after-recovery.prom').read_text().splitlines()
        require(required_metric_count(metrics, metric, 'source') ==
                required_metric_count(successor_metrics, metric, 'successor') == replica_query_parallelism,
                'fault-side scrapes do not match the selected replica query parallelism')
        placement[REPLICA_QUERY_PARALLELISM_FIELD] = verify_replica_query_samples(
            rows(directory / 'worker-ticks.jsonl'), operator, timing, bot['window_unix_ns'], replica_query_parallelism)
    if operator['mode'] in STRICT_OFFER_MODES:
        placement['unaffected_worker_cadence'] = summarize_unaffected_worker_cadence(
            rows(directory / 'worker-ticks.jsonl'), raw_bot, operator)
    sync_voters = ()
    if external_storage is not None:
        sync_voters = set(membership['voters']) - {placement['leader_fault']['failed_member']}
        placement[durable_volumes.FIELD] = external_storage
    resources = optional_resources(directory, membership, timing, bot['window_unix_ns'], require_sync_voters=sync_voters)
    return {'mode': operator['mode'], 'storage': storage, 'bot': bot, 'clock': timing, 'client': client,
            'recovery_durations_ns': durations, 'client_probe_evidence': observation, 'authority': snapshots, 'fence': fence,
            'source_real_entities_at_fault': source_real[0],
            'worker_progress': workers, 'membership': membership, 'resources': resources,
            'raw_sha256': evidence_digests(directory, membership['voters'], bool(placement),
                                          guarded_motion_v2=guarded_motion_v2, leader_first=leader_first, btrfs_nocow=btrfs_nocow,
                                          standby_leader_writes=standby_leader_writes, durable_backing=external_storage is not None,
                                          standby_cold_read=standby_cold_read_parallelism is not None,
                                          guarded_backup_route=guarded_backup_route,
                                          standby_failure_probe=standby_failure_probe_ms is not None),
            **placement, **gateway_proof, **setup}


def verify_complete_offer(result):
    bot = result['bot']
    rounds = bot['requested_rounds']
    operations = bot['operations']
    issues = list(bot['issues'])
    if operations.get('observation_frame', {}).get('attempts') != rounds:
        issues.append('incomplete_frame_offer')
    if operations.get('observe', {}).get('attempts') != rounds * bot['config']['observers']:
        issues.append('incomplete_observation_offer')
    issues.extend(result['unaffected_worker_cadence']['gate']['failures'])
    return issues


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('modes', nargs='*')
    parser.add_argument('--sticky-motion-pages', action='store_true',
                        help='verify explicit compact motion storage and marker delta in a sticky recovery mode')
    parser.add_argument('--guarded-motion-v2', action='store_true',
                        help='verify guarded V2 activity on the source and the recovered Worker')
    parser.add_argument('--leader-first', action='store_true',
                        help='verify the Leader SIGKILL and durable majority recovery before the Worker fault')
    parser.add_argument('--mmo-round-recovery', action='store_true',
                        help='verify opt-in logical recovery and separate replay counters in the two-fault fixture')
    parser.add_argument('--require-complete-offer', action='store_true',
                        help='require the complete loaded MMO offer and unaffected Worker cadence to pass')
    parser.add_argument('--btrfs-nocow', action='store_true', help='require NOCOW inheritance on both fixture volumes')
    parser.add_argument('--etcd-native-kv', action='store_true', help='verify the native etcd Worker build and actual KV requests')
    parser.add_argument('--standby-leader-writes', action='store_true',
                        help='verify an active Leader write preference and acknowledgements only on the standby Worker')
    parser.add_argument(SOAK_COMPACTION_LIMIT_FLAG, type=int,
                        help='require this native batch limit in every voter launch in a 600s soak')
    parser.add_argument(PRECISE_WORKER_FAULT_FLAG, action='store_true',
                        help='require recorded pre-fault preparation and SIGKILL at the original slot boundary')
    parser.add_argument(SETUP_BUDGET_FLAG, type=int, help='require this separate setup budget for the 600s soak')
    parser.add_argument(REPLICA_QUERY_PARALLELISM_FLAG, type=int,
                        help='require this replica query parallelism on every 25k soak Worker (2–16)')
    parser.add_argument(durable_volumes.FLAG, type=Path, help='require this exact external ext4 mount root')
    parser.add_argument(STANDBY_COLD_READ_FLAG, type=int,
                        help="verify guarded cold-read parallelism on the activated standby Worker")
    parser.add_argument(GUARDED_BACKUP_ROUTE_FLAG, action='store_true',
                        help="verify the Bot-only standby route and successful guarded input acknowledgements")
    parser.add_argument(STANDBY_FAILURE_PROBE_FLAG, type=int,
                        help='require this standby failure-probe grace and a single early fence')
    args = parser.parse_args()
    if args.sticky_motion_pages and set(args.modes) - STICKY_MODES:
        parser.error('--sticky-motion-pages requires a sticky recovery mode')
    if args.guarded_motion_v2 and not args.sticky_motion_pages:
        parser.error('--guarded-motion-v2 requires --sticky-motion-pages')
    if args.leader_first and not args.guarded_motion_v2:
        parser.error('--leader-first requires --guarded-motion-v2')
    if args.mmo_round_recovery and not args.leader_first:
        parser.error('--mmo-round-recovery requires --leader-first')
    if args.etcd_native_kv and not args.guarded_motion_v2:
        parser.error('--etcd-native-kv requires --guarded-motion-v2')
    if args.standby_leader_writes and not args.leader_first:
        parser.error('--standby-leader-writes requires --leader-first')
    modes = args.modes or sorted(p.name for p in args.root.iterdir() if (p / 'operator.json').is_file())
    try:
        for mode in modes:
            soak_compaction_tuning(mode, args.etcd_compaction_batch_limit, guarded_motion_v2=args.guarded_motion_v2)
            validate_precise_fault_mode(mode, args.precise_worker_fault, mmo_round_recovery=args.mmo_round_recovery)
            setup_budget(mode, args.setup_budget_seconds)
            validate_replica_query_parallelism(mode, args.replica_query_parallelism)
            validate_standby_cold_read(mode, args.standby_cold_read_parallelism, guarded_motion_v2=args.guarded_motion_v2)
            validate_guarded_backup_route(mode, args.guarded_backup_route, guarded_motion_v2=args.guarded_motion_v2)
            validate_standby_failure_probe(mode, args.standby_failure_probe_ms, guarded_motion_v2=args.guarded_motion_v2)
            durable_volumes.volume_root(mode, args.durable_volume_root, btrfs_nocow=args.btrfs_nocow)
    except ValueError as err:
        parser.error(str(err))
    if args.require_complete_offer and (set(modes) - STRICT_OFFER_MODES or not args.mmo_round_recovery):
        parser.error('--require-complete-offer requires 10k or 25k two-fault MMO round recovery evidence')
    if args.sticky_motion_pages and set(modes) - STICKY_MODES:
        parser.error('--sticky-motion-pages requires a sticky recovery mode')
    require(modes and len(set(modes)) == len(modes) and all(re.fullmatch('[a-z0-9_-]+', mode) for mode in modes),
            'no unique loaded recovery cases selected')
    cases, builds = {}, {}
    for mode in modes:
        try:
            directory = args.root / mode
            builds[mode] = verify_build(args.root, directory)
            result = verify_case(directory, builds[mode], sticky_motion_pages=args.sticky_motion_pages,
                                 guarded_motion_v2=args.guarded_motion_v2, leader_first=args.leader_first,
                                 mmo_round_recovery=args.mmo_round_recovery, btrfs_nocow=args.btrfs_nocow,
                                 etcd_native_kv=args.etcd_native_kv, standby_leader_writes=args.standby_leader_writes,
                                 compaction_batch_limit=args.etcd_compaction_batch_limit,
                                 precise_worker_fault=args.precise_worker_fault, setup_budget_seconds=args.setup_budget_seconds,
                                 replica_query_parallelism=args.replica_query_parallelism,
                                 durable_volume_root=args.durable_volume_root,
                                 standby_cold_read_parallelism=args.standby_cold_read_parallelism,
                                 guarded_backup_route=args.guarded_backup_route, standby_failure_probe_ms=args.standby_failure_probe_ms)
        except (OSError, KeyError, TypeError, ValueError) as err:
            raise ValueError(f'{mode}: {err}') from err
        cases[mode] = result
        duration = Decimal(result['recovery_durations_ns']['client_recovery_upper_bound_ns']) / NS_PER_MS
        print(f"{mode}: {duration:.3f} ms, {result['worker_progress']['proof']}, "
              f"{result['bot']['errors']} workload errors, {result['bot']['completed_rounds']}/{result['bot']['requested_rounds']} rounds")
    if all(mode in cases for mode in PLACEMENT_PAIR):
        coupled, sticky = PLACEMENT_PAIR
        layouts = [{key: value for key, value in cases[arm]['placement']['fixture'].items() if key != 'mode'}
                   for arm in (coupled, sticky)]
        require(all(builds[coupled][key] == builds[sticky][key] for key in ('commit', 'sha256', 'fixture_sha256'))
                and cases[coupled]['bot']['config'] == cases[sticky]['bot']['config']
                and cases[coupled]['clock']['boot_id'] == cases[sticky]['clock']['boot_id']
                and all(cases[coupled]['storage'][key] == cases[sticky]['storage'][key]
                        for key in ('kernel', 'machine', 'wal_fs', 'backend_fs', 'etcd_version'))
                and layouts[0] == layouts[1], 'placement comparison arms do not share one build, host, layout and live offer')
    args.output.write_text(json.dumps({'builds': builds, 'cases': cases}, separators=(',', ':')) + '\n')
    if args.require_complete_offer or STICKY_25K_SOAK_MODE in cases:
        failed = False
        for mode, result in cases.items():
            if not args.require_complete_offer and mode != STICKY_25K_SOAK_MODE:
                continue
            for issue in verify_complete_offer(result):
                print(f'{mode}: {issue}', file=sys.stderr)
                failed = True
        return int(failed)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
