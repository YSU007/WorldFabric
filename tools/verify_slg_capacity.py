#!/usr/bin/env python3
"""Check the Linux ordinary-volume SLG offer and preserve failed-window evidence."""

import argparse
from collections import defaultdict
from decimal import Decimal, localcontext
import json
from pathlib import Path

import verify_wal_media as wal
from wal_media_experiment import (MAX_SLG_WORK_CACHE_ROWS, SLG_CAMERAS, SLG_DURATION, SLG_ROUND_INTERVAL,
                                   SLG_SIZES, SLG_WORKERS, slg_capacity_args)
from worker_cadence import (DEADLINE_INDEX_KINDS, EVENT_PROJECTION_PATCH_KINDS,
                            TICK_CATCHUP_OUTCOMES, TIMER_TARGET_FINALIZE_KINDS, TIMER_TOPOLOGY_HINT_KINDS)
from workload_schedule import summarize_bot_schedule


REPLICA_SELECTIONS = ("reset_index", "reset_scan", "local_index", "local_scan")


def read_object(path):
    result = wal.read(path)
    wal.require(isinstance(result, dict), f'{path.name} must hold a JSON object')
    return result


def phase_counters(phase):
    counters = {}
    operations = phase['operations']
    wal.require(operations is None or isinstance(operations, dict), 'phase operations must be a JSON object')
    for name, row in (operations or {}).items():
        attempts, errors = row['attempts'], row['errors']
        wal.require(type(attempts) is int and type(errors) is int and 0 <= errors <= attempts,
                    f'invalid counters for {name}')
        counters[name] = attempts, errors
    for i, field in enumerate(('attempts', 'errors')):
        wal.require(type(phase[field]) is int and phase[field] == sum(row[i] for row in counters.values()),
                    f'phase {field} does not match its operations')
    return counters


def check_slg_workload(run, schedule, size, troop_parallelism=0):
    static, troops, _ = SLG_SIZES[size]
    interval, duration = SLG_ROUND_INTERVAL * wal.NS, SLG_DURATION * wal.NS
    rounds = len(range(0, duration, interval))
    expected = {
        'scenario': 'slg', 'backend': 'mesh', 'distribution': 'zoom', 'simulation_mode': 'event',
        'os': 'linux', 'architecture': 'arm64', 'gomaxprocs': 4, 'seed': 42, 'parallelism': 1,
        'bounds': {'Min': {'X': 0, 'Y': 0}, 'Max': {'X': 4096, 'Y': 4096}}, 'chunk_size': 16,
        'world_nodes': SLG_WORKERS, 'cells': SLG_WORKERS, 'ingress_endpoints': SLG_WORKERS,
        'entities_requested': static + troops, 'movers': troops, 'observers': SLG_CAMERAS,
        'batch_aoi': True, 'paced': True, 'tick_interval_ns': wal.NS // 20, 'round_interval_ns': interval,
        'duration_requested_ns': duration, 'rounds_requested': rounds,
    }
    issues = [f'unexpected Bot {key}' for key, value in expected.items() if run.get(key) != value]
    width = run.get('slg_troop_parallelism', 0)
    if type(width) is not int or width != troop_parallelism:
        issues.append('SLG troop dispatch width differs from the verified offer')

    expected_setup = {'discover': (1, 0), 'spawn_city': (static // 2, 0),
                      'spawn_resource': (static // 2, 0), 'spawn_troop': (troops, 0)}
    setup = phase_counters(run['setup'])
    if setup != expected_setup or run['entities_spawned'] != static + troops:
        issues.append('static and troop setup differs from the configured offer')

    computed = summarize_bot_schedule(run, None, 250)
    if schedule != computed:
        issues.append('recorded schedule disagrees with the Bot report')
    issues.extend(computed['failures'])
    start, end = run['workload_started_unix_ns'], run['workload_ended_unix_ns']
    if type(start) is not int or type(end) is not int or start <= 0 or end - start != duration:
        issues.append('measured wall window differs from the fixed offer')
    operations = phase_counters(run['workload'])
    if run['workload']['errors'] != 0:
        issues.append('workload returned application errors')
    phase_rounds = run.get('slg_phase_rounds', [])
    if troop_parallelism:
        issues.extend(check_slg_phases(run, operations, phase_rounds, troops))
    elif phase_rounds or run.get('slg_phase_rounds_omitted', 0):
        issues.append('legacy SLG offer unexpectedly contains phased dispatch')

    arrival, pending = run['arrivals'], run['marches_pending']
    march_attempts, march_errors = operations.get('march', (0, 0))
    polled = operations.get('arrival_poll', (0, 0))[0]
    if (type(arrival) is not int or type(pending) is not int or
            not 0 <= arrival <= polled or not 0 <= pending <= troops or
            arrival + pending != march_attempts - march_errors):
        issues.append('successful marches disagree with observed arrivals and remaining local pending troops')
    if type(arrival) is int and arrival == 0:
        issues.append('workload observed no arrivals')

    # With complete rounds and no application errors, march() submits every
    # idle troop, so pollArrivals() queries every troop once in each round.
    # March starts themselves vary because a troop waits until arrival.
    camera_counts = {
        f'camera_lod{lod}': sum(len(range((lod - step) % 3, SLG_CAMERAS, 3)) for step in range(rounds))
        for lod in range(3)
    }
    offered = {**camera_counts, 'camera_snapshot': rounds, 'arrival_poll': troops * rounds}
    if (any(operations.get(name, (0, 0))[0] != wanted for name, wanted in offered.items()) or
            any(name not in {*offered, 'march'} for name in operations) or
            sum(operations.get(name, (0, 0))[0] for name in camera_counts) != SLG_CAMERAS * rounds or
            not troops <= march_attempts <= troops * rounds):
        issues.append('camera capture, LOD, arrival polling or launch counts differ from complete rounds')

    latencies = {}
    for name in ('march', 'arrival_poll', 'camera_snapshot', *camera_counts):
        if name in operations:
            latency = run['workload']['operations'][name]['latency_ns']
            quantiles = [latency[key] for key in ('p50', 'p95', 'p99', 'p99_9', 'max')]
            wal.require(all(type(v) is int and v >= 0 for v in quantiles) and quantiles == sorted(quantiles),
                        f'invalid latency quantiles for {name}')
            latencies[name] = latency
    result = {
        'expected_shape': expected, 'setup_operations': setup, 'setup_elapsed_ns': run['setup']['elapsed_ns'],
        'entities_spawned': run['entities_spawned'], 'round_schedule': computed, 'operations': operations,
        'expected_operations_for_complete_rounds': offered, 'window_unix_ns': [start, end],
        'arrivals_observed': arrival, 'marches_pending_at_bot': pending, 'latency_ns': latencies, 'issues': issues,
    }
    if troop_parallelism:
        result['slg_troop_parallelism'] = width
        result['slg_phase_rounds'] = phase_rounds
    return result


def check_slg_phases(run, operations, phase_rounds, troops):
    started = run['round_schedule']['started']
    if not isinstance(phase_rounds, list) or len(phase_rounds) != started or run.get('slg_phase_rounds_omitted', 0):
        return ['phased SLG evidence does not cover each started round']
    issues = []
    partial = run['round_schedule']['interrupted'] != 0 or run['workload']['errors'] != 0
    window_start, window_end = run['workload_started_unix_ns'], run['workload_ended_unix_ns']
    aggregate = {name: [0, 0] for name in ('launch', 'poll', 'cameras')}
    arrivals = 0
    pending = 0
    prior_round_end = window_start
    for index, round_ in enumerate(phase_rounds):
        begin, elapsed = round_['started_unix_ns'], round_['elapsed_ns']
        if round_['round'] != index or not prior_round_end <= begin < window_end or elapsed < 0:
            issues.append(f'phased SLG round {index} has invalid ordering or timing')
        last_end = begin
        absent = False
        for name in aggregate:
            phase = round_.get(name)
            if phase is None:
                if not partial or index < run['rounds_completed']:
                    issues.append(f'phased SLG round {index} omitted {name}')
                absent = True
                continue
            start, elapsed_ns = phase['started_unix_ns'], phase['elapsed_ns']
            planned, attempts, errors, confirmed = (phase[key] for key in ('planned', 'attempts', 'errors', 'confirmed'))
            arrived, overdue = (phase.get(key, 0) for key in ('arrivals', 'overdue_observed'))
            expected = troops - pending if name == 'launch' else pending if name == 'poll' else SLG_CAMERAS + 1
            if (absent or not last_end <= start <= begin + elapsed or (start >= window_end and attempts != 0) or
                    elapsed_ns < 0 or start + elapsed_ns > begin + elapsed or
                    planned != expected or not 0 <= errors <= attempts <= planned or confirmed != attempts - errors or
                    not 0 <= arrived + overdue <= confirmed or (name != 'poll' and (arrived or overdue))):
                issues.append(f'phased SLG round {index} has inconsistent {name} evidence')
            if not partial and attempts != planned:
                issues.append(f'phased SLG round {index} did not complete the {name} offer')
            aggregate[name][0] += attempts
            aggregate[name][1] += errors
            arrivals += arrived
            if name == 'launch':
                pending += confirmed
            elif name == 'poll':
                pending -= arrived
            last_end = start + elapsed_ns
        prior_round_end = begin + elapsed
    expected_camera = [sum(value[i] for name, value in operations.items() if name.startswith('camera_')) for i in range(2)]
    if (tuple(aggregate['launch']) != operations.get('march', (0, 0)) or
            tuple(aggregate['poll']) != operations.get('arrival_poll', (0, 0)) or
            aggregate['cameras'] != expected_camera or arrivals != run['arrivals'] or pending != run['marches_pending']):
        issues.append('phased SLG operation totals disagree with the Bot report')
    return issues


def check_slg_cadence(capacity, start, end):
    cadence = wal.read(capacity / 'worker-cadence.json')
    wal.require(0 < start < end and
                (cadence['workload_started_unix_ns'], cadence['workload_ended_unix_ns'], cadence['workload_ns']) ==
                (start, end, end - start), 'Worker cadence does not cover the offered window')
    stats = wal.worker_samples(capacity, start, end, cadence, SLG_WORKERS)
    gate = cadence['gate']
    wal.require(gate['min_success_hz'] == 18 and gate['min_coverage'] == Decimal('0.8'),
                'Worker cadence gate differs from the fixture')
    issues = [f'{worker}: Worker cadence falls below configured coverage or successful Tick Hz'
              for worker, value in stats.items()
              if value['coverage'] < gate['min_coverage'] or value['success_hz'] < gate['min_success_hz']]
    issues.extend(f'{worker}: Worker Tick errors' for worker, value in stats.items() if value['failures'])
    issues.extend(gate['failures'])
    return {'workers': stats, 'gate': gate, 'issues': issues}


def check_deadline_index(capacity, start, end, workers, enabled):
    # Keep sparse execution samples separate from background projection refreshes.
    by_worker = defaultdict(list)
    for row in wal.rows(capacity / 'worker-ticks.jsonl'):
        if wal.in_window(row, start, end):
            by_worker[row['worker']].append(row)
    wal.require(set(by_worker) == set(workers), 'deadline index evidence covers a different Worker set')

    stats = {}
    issues = []
    for worker in workers:
        sample = by_worker[worker]
        counters = [row.get('work_tick_deadline_index') for row in sample]
        if not enabled and all(row is None for row in counters):
            continue
        wal.require(len(sample) >= 2 and all(isinstance(row, dict) and set(row) == set(DEADLINE_INDEX_KINDS)
                                            for row in counters), f'{worker}: incomplete deadline index counters')
        for row in counters:
            wal.require(all(type(n) is int and n >= 0 for n in row.values()), f'{worker}: invalid deadline index counters')
        changes = {kind: wal.delta([row[kind] for row in counters], f'{worker} deadline index {kind}')
                   for kind in DEADLINE_INDEX_KINDS}
        if not enabled:
            if any(any(row.values()) for row in counters):
                issues.append(f'{worker}: deadline index activity in the control arm')
            continue
        entry = {
            'covered_ns': workers[worker]['covered_ns'], 'samples': len(sample),
            'sparse': {kind: changes[kind] for kind in DEADLINE_INDEX_KINDS if not kind.startswith('projection_')},
            'projection': {'attempt': changes['projection_attempt'], 'success': changes['projection_success']},
        }
        oldest = [row.get('work_tick_oldest_due', {}).get('seconds') for row in sample]
        if all(value is not None for value in oldest):
            ages = [wal.decimal(value) for value in oldest]
            entry['oldest_due_seconds'] = {'max': max(ages), 'last': ages[-1]}
        timing = [row.get('event_timer_settlement_delay', {}).get('timer') for row in sample]
        if all(value is not None for value in timing):
            events = wal.delta([wal.count(row['count']) for row in timing], f'{worker} settlement count')
            seconds = wal.delta([wal.decimal(row['sum_seconds']) for row in timing], f'{worker} settlement duration')
            entry['settlement_delay'] = {'count': events, 'sum_seconds': seconds}
            if events:
                entry['settlement_delay']['mean_seconds'] = wal.checked_ratio(seconds, events)
        stats[worker] = entry
    if enabled and not any(row['sparse']['success'] for row in stats.values()):
        issues.append('deadline index produced no successful sparse samples during the workload')
    return {'enabled': enabled, 'workers': stats, 'issues': issues}


def check_timer_target_finalize(capacity, start, end, workers, enabled):
    by_worker = defaultdict(list)
    for row in wal.rows(capacity / 'worker-ticks.jsonl'):
        if wal.in_window(row, start, end):
            by_worker[row['worker']].append(row.get('timer_target_finalize'))
    wal.require(set(by_worker) == set(workers), 'timer target finalize evidence covers a different Worker set')

    stats = {}
    issues = []
    for worker, observations in by_worker.items():
        if not enabled:
            wal.require(all(row is None for row in observations),
                        f'{worker}: timer target finalize metrics present in the control arm')
            continue
        wal.require(len(observations) >= 2 and all(isinstance(row, dict) and set(row) == set(TIMER_TARGET_FINALIZE_KINDS)
                                                  for row in observations),
                    f'{worker}: absent or incomplete timer target finalize counters')
        wal.require(all(type(n) is int and n >= 0 for row in observations for n in row.values()),
                    f'{worker}: invalid timer target finalize counters')
        stats[worker] = {kind: wal.delta([row[kind] for row in observations], f'{worker} timer target finalize {kind}')
                         for kind in TIMER_TARGET_FINALIZE_KINDS}
        if stats[worker]['unsupported']:
            issues.append(f'{worker}: target did not support the timer finalize endpoint during the workload')
    if enabled and not any(v['target_applied'] for v in stats.values()):
        issues.append('no acknowledged target timer finalize writes during the workload')
    return {'enabled': enabled, 'workers': stats, 'issues': issues}


def check_timer_topology_hint(capacity, start, end, workers, enabled):
    by_worker = defaultdict(list)
    for row in wal.rows(capacity / 'worker-ticks.jsonl'):
        if wal.in_window(row, start, end):
            by_worker[row['worker']].append(row.get('timer_topology_hint'))
    wal.require(set(by_worker) == set(workers), 'timer topology hint evidence covers a different Worker set')

    stats = {}
    for worker, observations in by_worker.items():
        if not enabled:
            wal.require(all(row is None for row in observations),
                        f'{worker}: timer topology hint metrics present in the control arm')
            continue
        wal.require(len(observations) >= 2 and all(isinstance(row, dict) and set(row) == set(TIMER_TOPOLOGY_HINT_KINDS)
                                                  for row in observations),
                    f'{worker}: absent or incomplete timer topology hint counters')
        wal.require(all(type(n) is int and n >= 0 for row in observations for n in row.values()),
                    f'{worker}: invalid timer topology hint counters')
        stats[worker] = {kind: wal.delta([row[kind] for row in observations], f'{worker} timer topology hint {kind}')
                         for kind in TIMER_TOPOLOGY_HINT_KINDS}
    issues = []
    if enabled and not any(v['confirmed'] and v['avoided_reads'] for v in stats.values()):
        issues.append('no acknowledged hinted timer routes avoided a topology read during the workload')
    return {'enabled': enabled, 'workers': stats, 'issues': issues}


def check_worker_tick_catchup(capacity, start, end, workers, enabled):
    by_worker = defaultdict(list)
    for row in wal.rows(capacity / 'worker-ticks.jsonl'):
        if wal.in_window(row, start, end):
            by_worker[row['worker']].append(row.get('worker_tick_catchup'))
    wal.require(set(by_worker) == set(workers), 'Tick catch-up evidence covers a different Worker set')
    stats = {}
    expected = {*TICK_CATCHUP_OUTCOMES, 'max_retained'}
    for worker, observations in by_worker.items():
        if not enabled:
            wal.require(all(row is None for row in observations), f'{worker}: catch-up metrics in the control arm')
            continue
        wal.require(len(observations) >= 2 and all(isinstance(row, dict) and set(row) == expected for row in observations),
                    f'{worker}: absent or incomplete Tick catch-up metrics')
        wal.require(all(type(n) is int and n >= 0 for row in observations for n in row.values()),
                    f'{worker}: invalid Tick catch-up metrics')
        wal.require(all(row['max_retained'] == 2 for row in observations), f'{worker}: Tick catch-up bound must be two')
        stats[worker] = {'max_retained': 2, **{
            outcome: wal.delta([row[outcome] for row in observations], f'{worker} Tick catch-up {outcome}')
            for outcome in TICK_CATCHUP_OUTCOMES
        }}
    return {'enabled': enabled, 'workers': stats}


def check_paged_projection(capacity, start, end, workers, enabled):
    by_worker = defaultdict(list)
    for row in wal.rows(capacity / 'worker-ticks.jsonl'):
        if wal.in_window(row, start, end):
            by_worker[row['worker']].append(row.get('event_projection_patch'))
    wal.require(set(by_worker) == set(workers), 'paged projection evidence covers a different Worker set')

    stats = {}
    issues = []
    for worker, counters in by_worker.items():
        if not enabled and all(row is None for row in counters):
            continue
        wal.require(len(counters) >= 2 and all(isinstance(row, dict) and set(row) == set(EVENT_PROJECTION_PATCH_KINDS)
                                              for row in counters), f'{worker}: incomplete paged projection counters')
        for row in counters:
            wal.require(all(type(n) is int and n >= 0 for n in row.values()), f'{worker}: invalid paged projection counters')
        if not enabled:
            issues.append(f'{worker}: paged projection metrics present in the control arm')
            continue
        stats[worker] = {kind: wal.delta([row[kind] for row in counters], f'{worker} paged projection {kind}')
                         for kind in EVENT_PROJECTION_PATCH_KINDS}
    if enabled and not any(values['publications'] for values in stats.values()):
        issues.append('paged projection published no sparse mutations during the workload')
    return {'enabled': enabled, 'workers': stats, 'issues': issues}


def check_replica_selections(capacity, start, end, workers, enabled):
    by_worker = defaultdict(list)
    for row in wal.rows(capacity / 'worker-ticks.jsonl'):
        if wal.in_window(row, start, end):
            by_worker[row['worker']].append(row)
    wal.require(set(by_worker) == set(workers), 'replica selection evidence covers a different Worker set')

    if not enabled and all('replica_selections' not in row for samples in by_worker.values() for row in samples):
        return {'enabled': False, 'status': 'unavailable', 'workers': {}, 'issues': []}

    stats, issues = {}, []
    for worker, samples in sorted(by_worker.items()):
        counters = [row.get('replica_selections') for row in samples]
        wal.require(len(counters) >= 2 and all(isinstance(row, dict) and row.keys() == set(REPLICA_SELECTIONS)
                                               for row in counters), f'{worker}: incomplete replica selection counters')
        wal.require(all(type(n) is int and n >= 0 for row in counters for n in row.values()),
                    f'{worker}: invalid replica selection counters')
        changes = {kind: wal.delta([row[kind] for row in counters], f'{worker} replica selection {kind}')
                   for kind in REPLICA_SELECTIONS}
        if not enabled and (changes['reset_index'] or changes['local_index']):
            issues.append(f'{worker}: indexed replica selections in the scan control arm')
        stats[worker] = {'samples': len(counters),
                         'window_unix_ns': [samples[0]['started_unix_ns'], samples[-1]['ended_unix_ns']],
                         'first': counters[0], 'last': counters[-1], 'delta': changes}
    totals = {kind: sum(row['delta'][kind] for row in stats.values()) for kind in REPLICA_SELECTIONS}
    return {'enabled': enabled, 'status': 'measured', 'workers': stats, 'totals': totals, 'issues': issues}


def check_etcd_leader_preference(capacity, start, end, workers, reads, writes):
    wal.require(not writes or reads, 'etcd leader write preference requires read preference')
    by_worker = defaultdict(list)
    for row in wal.rows(capacity / 'worker-ticks.jsonl'):
        if wal.in_window(row, start, end):
            by_worker[row['worker']].append(row)
    wal.require(set(by_worker) == set(workers), 'etcd leader hint evidence covers a different Worker set')

    stats, issues = {}, []
    for worker, samples in sorted(by_worker.items()):
        entry = {}
        for mode, enabled in (('read', reads), ('write', writes)):
            field = f'etcd_leader_{mode}_hint'
            if not enabled:
                wal.require(all(field not in row for row in samples),
                            f'{worker}: etcd leader {mode} hint metrics present in the control arm')
                continue
            keys = {'active'} if mode == 'read' else {'active', 'enabled', 'preferred_write_acks'}
            observations = [row.get(field) for row in samples]
            wal.require(len(observations) >= 2 and all(isinstance(row, dict) and set(row) == keys
                                                       for row in observations),
                        f'{worker}: absent or incomplete etcd leader {mode} hint metrics')
            wal.require(all(type(row['active']) is int and row['active'] in (0, 1) for row in observations),
                        f'{worker}: invalid etcd leader {mode} hint gauge')
            active = sum(row['active'] for row in observations)
            entry[f'{mode}_active_samples'] = active
            if not active:
                issues.append(f'{worker}: no active etcd leader {mode} hint during the workload')
            if mode == 'write':
                wal.require(all(type(row['enabled']) is int and row['enabled'] == 1 and
                                type(row['preferred_write_acks']) is int and row['preferred_write_acks'] >= 0
                                for row in observations), f'{worker}: invalid etcd leader write metrics')
                entry['preferred_write_acks'] = wal.delta(
                    [row['preferred_write_acks'] for row in observations], f'{worker} preferred write acknowledgments')
        if entry:
            stats[worker] = entry
    if writes and not any(row['preferred_write_acks'] for row in stats.values()):
        issues.append('no acknowledged etcd leader preferred writes during the workload')
    return {'reads_enabled': reads, 'writes_enabled': writes, 'workers': stats, 'issues': issues}


def check_slg_storage(trial, capacity, build, size, start, end, work_cache_rows=0, event_work_marker_delta=False,
                      troop_parallelism=0, event_work_marker_departures=False, *, event_timer_work_cache=False,
                      event_settled_work_cache=False, durable_event_timer_transfer=False,
                      event_work_marker_watch=False, event_anchored_plans=False,
                      event_deadline_work_index=False,
                      durable_event_timer_activation=False, durable_sticky_ownership=False,
                      durable_event_timer_target_finalize=False, worker_tick_catchup=False, event_deadline_paged_projection=False,
                      durable_event_timer_topology_hint=False,
                      replica_spatial_index=False, slg_chunk_coverage=False, slg_focused_cameras=False,
                      etcd_leader_read_preference=False, etcd_leader_write_preference=False):
    layout = wal.read(capacity / 'etcd-layout.json')
    membership = wal.check_cluster(capacity, layout, False)
    mounts, command = wal.check_mounts(trial, 'A1', layout, membership, build)
    wal.require(type(work_cache_rows) is int and 0 <= work_cache_rows <= MAX_SLG_WORK_CACHE_ROWS,
                'invalid reported revisioned work cache bound')
    wal.require(type(event_work_marker_delta) is bool, 'invalid reported event marker proof setting')
    wal.require(type(event_work_marker_departures) is bool and (not event_work_marker_departures or event_work_marker_delta),
                'invalid reported event departure proof setting')
    expected = slg_capacity_args(size, work_cache_rows, event_work_marker_delta, troop_parallelism,
                                 event_work_marker_departures, event_timer_work_cache=event_timer_work_cache,
                                 event_settled_work_cache=event_settled_work_cache,
                                 durable_event_timer_transfer=durable_event_timer_transfer,
                                 event_work_marker_watch=event_work_marker_watch,
                                 event_anchored_plans=event_anchored_plans,
                                 event_deadline_work_index=event_deadline_work_index,
                                 worker_tick_catchup=worker_tick_catchup,
                                 durable_event_timer_activation=durable_event_timer_activation,
                                 durable_event_timer_target_finalize=durable_event_timer_target_finalize,
                                 durable_event_timer_topology_hint=durable_event_timer_topology_hint,
                                 durable_sticky_ownership=durable_sticky_ownership,
                                 event_deadline_paged_projection=event_deadline_paged_projection,
                                 replica_spatial_index=replica_spatial_index, slg_chunk_coverage=slg_chunk_coverage,
                                 slg_focused_cameras=slg_focused_cameras,
                                 etcd_leader_read_preference=etcd_leader_read_preference,
                                 etcd_leader_write_preference=etcd_leader_write_preference)
    if 'auto_compaction' in layout:
        expected.extend(('--etcd-retention-seconds', str(layout['auto_compaction']['retention_seconds'])))
    if 'quota_backend_bytes' in layout:
        expected.extend(('--etcd-quota-backend-bytes', str(layout['quota_backend_bytes'])))
    wal.require(command.count('--output') == 1 and command[command.index('--output'):] == expected,
                'recorded process arguments differ from the selected SLG fixture')
    return {'mounts': mounts, 'membership': membership, 'layout': layout,
            'resources': wal.storage_samples(capacity, start, end, allow_partial_process=True)}


def verify_trial(root, size, troop_parallelism=0, *, event_timer_work_cache=False, event_settled_work_cache=False,
                 durable_event_timer_transfer=False, event_work_marker_watch=False, event_anchored_plans=False,
                 event_deadline_work_index=False,
                 durable_event_timer_activation=False, durable_sticky_ownership=False,
                 durable_event_timer_target_finalize=False, worker_tick_catchup=False, event_deadline_paged_projection=False,
                 durable_event_timer_topology_hint=False,
                 replica_spatial_index=False, slg_chunk_coverage=False, slg_focused_cameras=False,
                 etcd_leader_read_preference=False, etcd_leader_write_preference=False):
    trial = root / 'A1'
    capacity = trial / 'capacity' / f'slg-{SLG_WORKERS}'
    result = {'size': size, 'raw_evidence': str(trial), 'issues': []}

    def capture(section, verify):
        try:
            result[section] = verify()
        except (OSError, ValueError, KeyError, TypeError, IndexError, ArithmeticError) as err:
            result['issues'].append(f'{section}: {err}')
        return result.get(section)

    build = capture('build', lambda: read_object(root / 'build.json'))
    if build is not None:
        capture('verified_binary_sha256', lambda: wal.verify_build(root, build, False))
    exit_code = capture('capacity_exit', lambda: int((trial / 'capacity.exit').read_text()))
    if exit_code is not None and exit_code != 0:
        result['issues'].append(f'capacity exited {exit_code}')
    run = capture('bot', lambda: read_object(capacity / 'report.json'))
    if run is not None:
        observed = run.get('event_timer_work_cache', False)
        if type(observed) is not bool or observed != event_timer_work_cache:
            result['issues'].append('reported event timer work cache setting differs from the verified offer')
        if run.get('event_settled_work_cache', False) is not event_settled_work_cache:
            result['issues'].append('reported event settled work cache setting differs from the verified offer')
        if run.get('event_deadline_work_index', False) is not event_deadline_work_index:
            result['issues'].append('SLG event deadline work index differs from the verified offer')
        if run.get('worker_tick_catchup', False) is not worker_tick_catchup:
            result['issues'].append('SLG Worker Tick catch-up differs from the verified offer')
        if run.get('event_deadline_paged_projection', False) is not event_deadline_paged_projection:
            result['issues'].append('SLG paged projection differs from the verified offer')
        if run.get('replica_spatial_index', False) is not replica_spatial_index:
            result['issues'].append('SLG replica spatial index differs from the verified offer')
        if run.get('slg_chunk_coverage', False) is not slg_chunk_coverage:
            result['issues'].append('SLG chunk coverage differs from the verified offer')
        if run.get('slg_focused_cameras', False) is not slg_focused_cameras:
            result['issues'].append('SLG focused cameras differ from the verified offer')
        if run.get('event_work_marker_watch', False) is not event_work_marker_watch:
            result['issues'].append('SLG event work Watch differs from the verified offer')
        if run.get('durable_event_timer_transfer', False) is not durable_event_timer_transfer:
            result['issues'].append('SLG durable due timer transfer differs from the verified offer')
        if run.get('durable_event_timer_topology_hint', False) is not durable_event_timer_topology_hint:
            result['issues'].append('SLG timer topology hint differs from the verified offer')
        if run.get('durable_event_timer_target_finalize', False) is not durable_event_timer_target_finalize:
            result['issues'].append('SLG timer target finalize differs from the verified offer')
        if run.get('durable_event_timer_activation', False) is not durable_event_timer_activation:
            result['issues'].append('SLG read-only timer activation differs from the verified offer')
        if run.get('durable_sticky_ownership', False) is not durable_sticky_ownership:
            result['issues'].append('SLG authority placement mode differs from the verified offer')
        if run.get('event_anchored_plans', False) is not event_anchored_plans:
            result['issues'].append('SLG anchored plans differ from the verified offer')
        if run.get('etcd_leader_read_preference', False) is not etcd_leader_read_preference:
            result['issues'].append('SLG etcd leader read preference differs from the verified offer')
        if run.get('etcd_leader_write_preference', False) is not etcd_leader_write_preference:
            result['issues'].append('SLG etcd leader write preference differs from the verified offer')
        if build is not None and (run.get('git_commit') != build.get('commit') or run.get('git_modified') is not False):
            result['issues'].append('Bot report does not identify the staged source')
        workload = capture('workload', lambda: check_slg_workload(run, wal.read(capacity / 'bot-schedule.json'), size,
                                                                 troop_parallelism))
        if workload is not None:
            result['issues'].extend(workload['issues'])
        start = run.get('workload_started_unix_ns')
        end = run.get('workload_ended_unix_ns')
        if type(start) is int and type(end) is int and 0 < start < end:
            cadence = capture('cadence', lambda: check_slg_cadence(capacity, start, end))
            if cadence is not None:
                result['issues'].extend(cadence['issues'])
                deadline_index = capture('deadline_index', lambda: check_deadline_index(
                    capacity, start, end, cadence['workers'], event_deadline_work_index))
                if deadline_index is not None:
                    result['issues'].extend(deadline_index['issues'])
                target_finalize = capture('timer_target_finalize', lambda: check_timer_target_finalize(
                    capacity, start, end, cadence['workers'], durable_event_timer_target_finalize))
                if target_finalize is not None:
                    result['issues'].extend(target_finalize['issues'])
                topology_hint = capture('timer_topology_hint', lambda: check_timer_topology_hint(
                    capacity, start, end, cadence['workers'], durable_event_timer_topology_hint))
                if topology_hint is not None:
                    result['issues'].extend(topology_hint['issues'])
                capture('worker_tick_catchup', lambda: check_worker_tick_catchup(
                    capacity, start, end, cadence['workers'], worker_tick_catchup))
                paged_projection = capture('paged_projection', lambda: check_paged_projection(
                    capacity, start, end, cadence['workers'], event_deadline_paged_projection))
                if paged_projection is not None:
                    result['issues'].extend(paged_projection['issues'])
                replica_selections = capture('replica_selections', lambda: check_replica_selections(
                    capacity, start, end, cadence['workers'], replica_spatial_index))
                if replica_selections is not None:
                    result['issues'].extend(replica_selections['issues'])
                preference = capture('etcd_leader_preference', lambda: check_etcd_leader_preference(
                    capacity, start, end, cadence['workers'], etcd_leader_read_preference, etcd_leader_write_preference))
                if preference is not None:
                    result['issues'].extend(preference['issues'])
            if build is not None:
                capture('storage', lambda: check_slg_storage(trial, capacity, build, size, start, end,
                                                            run.get('work_cache_rows', 0),
                                                            run.get('event_work_marker_delta', False), troop_parallelism,
                                                            run.get('event_work_marker_departures', False),
                                                            event_timer_work_cache=event_timer_work_cache,
                                                            event_settled_work_cache=event_settled_work_cache,
                                                            durable_event_timer_transfer=durable_event_timer_transfer,
                                                            event_work_marker_watch=event_work_marker_watch,
                                                            event_anchored_plans=event_anchored_plans,
                                                            event_deadline_work_index=event_deadline_work_index,
                                                            worker_tick_catchup=worker_tick_catchup,
                                                            durable_event_timer_activation=durable_event_timer_activation,
                                                            durable_event_timer_target_finalize=durable_event_timer_target_finalize,
                                                            durable_event_timer_topology_hint=durable_event_timer_topology_hint,
                                                            durable_sticky_ownership=durable_sticky_ownership,
                                                            event_deadline_paged_projection=event_deadline_paged_projection,
                                                            replica_spatial_index=replica_spatial_index,
                                                            slg_chunk_coverage=slg_chunk_coverage,
                                                            slg_focused_cameras=slg_focused_cameras,
                                                            etcd_leader_read_preference=etcd_leader_read_preference,
                                                            etcd_leader_write_preference=etcd_leader_write_preference))
        else:
            result['issues'].append('the Bot did not start a measurable workload')
    result['passed'] = not result['issues']
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--slg-size', choices=SLG_SIZES, required=True)
    parser.add_argument('--replica-spatial-index', action='store_true',
                        help='require indexed replica selection and per-Worker counter evidence')
    parser.add_argument('--slg-chunk-coverage', action='store_true',
                        help='require exact chunk coverage masks in the Bot report and command')
    parser.add_argument('--slg-focused-cameras', action='store_true',
                        help='require focused camera centers in the Bot report and command')
    parser.add_argument('--slg-troop-parallelism', type=int, choices=range(1, 33), default=0, metavar='1–32',
                        help='require the phased troop dispatch policy and width in the evidence')
    parser.add_argument('--event-timer-work-cache', action='store_true',
                        help='require the experimental timer cache in the report and recorded command')
    parser.add_argument('--event-settled-work-cache', action='store_true',
                        help='require the settled cache in the report and recorded command')
    parser.add_argument('--event-deadline-work-index', action='store_true',
                        help='require the deadline index in the report and recorded command')
    parser.add_argument('--worker-tick-catchup', action='store_true',
                        help='require bounded Tick catch-up in the report, command and per-Worker metrics')
    parser.add_argument('--event-deadline-paged-projection', action='store_true',
                        help='require sparse paged projection in the report, command and Worker metrics')
    parser.add_argument('--event-work-marker-watch', action='store_true',
                        help='require the Watch setting in the report and fixture command')
    parser.add_argument('--durable-event-timer-transfer', action='store_true',
                        help='require direct due timer transfers in the experiment command and Worker settings')
    parser.add_argument("--durable-event-timer-target-finalize", action="store_true",
                        help="delegate newly prepared V5 due timer transfers to their target Worker")
    parser.add_argument("--durable-event-timer-topology-hint", action="store_true",
                        help="reuse the observed topology for cross-cell V5 timers")
    parser.add_argument('--durable-event-timer-activation', action='store_true',
                        help='require read-only activation in the offer and recorded report')
    parser.add_argument('--durable-sticky-ownership', action='store_true',
                        help='verify that the workload ran in sticky authority mode')
    parser.add_argument('--event-anchored-plans', action='store_true',
                        help='require anchored plans in the experiment command and Worker settings')
    parser.add_argument('--etcd-leader-read-preference', action='store_true',
                        help='require an active etcd leader read hint on every Worker')
    parser.add_argument('--etcd-leader-write-preference', action='store_true',
                        help='require etcd leader write hints and acknowledged preferred writes')
    args = parser.parse_args()
    if args.etcd_leader_write_preference and not args.etcd_leader_read_preference:
        parser.error('--etcd-leader-write-preference requires --etcd-leader-read-preference')
    if args.event_settled_work_cache and not args.event_timer_work_cache:
        parser.error('--event-settled-work-cache requires --event-timer-work-cache')
    if args.event_deadline_work_index and not args.event_settled_work_cache:
        parser.error('--event-deadline-work-index requires --event-settled-work-cache')
    if args.worker_tick_catchup and not args.event_deadline_work_index:
        parser.error('--worker-tick-catchup requires --event-deadline-work-index')
    if args.durable_event_timer_target_finalize and (not args.durable_event_timer_transfer or
                                               not args.event_deadline_work_index or args.durable_sticky_ownership):
        parser.error("--durable-event-timer-target-finalize requires --durable-event-timer-transfer and --event-deadline-work-index with spatially coupled ownership")
    if args.durable_event_timer_topology_hint and not args.durable_event_timer_target_finalize:
        parser.error("--durable-event-timer-topology-hint requires --durable-event-timer-target-finalize")
    if args.event_deadline_paged_projection and not args.event_deadline_work_index:
        parser.error("--event-deadline-paged-projection requires --event-deadline-work-index")
    if args.durable_event_timer_activation and not args.durable_event_timer_transfer:
        parser.error('--durable-event-timer-activation requires --durable-event-timer-transfer')
    with localcontext() as exact:
        exact.prec = 50
        result = verify_trial(args.root, args.slg_size, args.slg_troop_parallelism,
                              event_timer_work_cache=args.event_timer_work_cache,
                              event_settled_work_cache=args.event_settled_work_cache,
                              durable_event_timer_transfer=args.durable_event_timer_transfer,
                              event_work_marker_watch=args.event_work_marker_watch,
                              event_anchored_plans=args.event_anchored_plans,
                              event_deadline_work_index=args.event_deadline_work_index,
                              worker_tick_catchup=args.worker_tick_catchup,
                              durable_event_timer_activation=args.durable_event_timer_activation,
                              durable_event_timer_target_finalize=args.durable_event_timer_target_finalize,
                              durable_event_timer_topology_hint=args.durable_event_timer_topology_hint,
                              durable_sticky_ownership=args.durable_sticky_ownership,
                              event_deadline_paged_projection=args.event_deadline_paged_projection,
                              replica_spatial_index=args.replica_spatial_index,
                              slg_chunk_coverage=args.slg_chunk_coverage, slg_focused_cameras=args.slg_focused_cameras,
                              etcd_leader_read_preference=args.etcd_leader_read_preference,
                              etcd_leader_write_preference=args.etcd_leader_write_preference)
    with args.output.open('x') as stream:
        json.dump(result, stream, indent=2, default=str)
        stream.write('\n')
    return int(not result['passed'])


if __name__ == '__main__':
    raise SystemExit(main())
