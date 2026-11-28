#!/usr/bin/env python3
"""Check the Linux ordinary-volume SLG offer and preserve failed-window evidence."""

import argparse
from decimal import Decimal, localcontext
import json
from pathlib import Path

import verify_wal_media as wal
from wal_media_experiment import (MAX_SLG_WORK_CACHE_ROWS, SLG_CAMERAS, SLG_DURATION, SLG_ROUND_INTERVAL,
                                   SLG_SIZES, SLG_WORKERS, slg_capacity_args)
from workload_schedule import summarize_bot_schedule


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


def check_slg_workload(run, schedule, size):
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
    return {
        'expected_shape': expected, 'setup_operations': setup, 'setup_elapsed_ns': run['setup']['elapsed_ns'],
        'entities_spawned': run['entities_spawned'], 'round_schedule': computed, 'operations': operations,
        'expected_operations_for_complete_rounds': offered, 'window_unix_ns': [start, end],
        'arrivals_observed': arrival, 'marches_pending_at_bot': pending, 'latency_ns': latencies, 'issues': issues,
    }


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


def check_slg_storage(trial, capacity, build, size, start, end, work_cache_rows=0, event_work_marker_delta=False):
    layout = wal.read(capacity / 'etcd-layout.json')
    membership = wal.check_cluster(capacity, layout, False)
    mounts, command = wal.check_mounts(trial, 'A1', layout, membership, build)
    wal.require(type(work_cache_rows) is int and 0 <= work_cache_rows <= MAX_SLG_WORK_CACHE_ROWS,
                'invalid reported revisioned work cache bound')
    wal.require(type(event_work_marker_delta) is bool, 'invalid reported event marker proof setting')
    expected = slg_capacity_args(size, work_cache_rows, event_work_marker_delta)
    if 'auto_compaction' in layout:
        expected.extend(('--etcd-retention-seconds', str(layout['auto_compaction']['retention_seconds'])))
    if 'quota_backend_bytes' in layout:
        expected.extend(('--etcd-quota-backend-bytes', str(layout['quota_backend_bytes'])))
    wal.require(command.count('--output') == 1 and command[command.index('--output'):] == expected,
                'recorded process arguments differ from the selected SLG fixture')
    return {'mounts': mounts, 'membership': membership, 'layout': layout,
            'resources': wal.storage_samples(capacity, start, end, allow_partial_process=True)}


def verify_trial(root, size):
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
        if build is not None and (run.get('git_commit') != build.get('commit') or run.get('git_modified') is not False):
            result['issues'].append('Bot report does not identify the staged source')
        workload = capture('workload', lambda: check_slg_workload(run, wal.read(capacity / 'bot-schedule.json'), size))
        if workload is not None:
            result['issues'].extend(workload['issues'])
        start = run.get('workload_started_unix_ns')
        end = run.get('workload_ended_unix_ns')
        if type(start) is int and type(end) is int and 0 < start < end:
            cadence = capture('cadence', lambda: check_slg_cadence(capacity, start, end))
            if cadence is not None:
                result['issues'].extend(cadence['issues'])
            if build is not None:
                capture('storage', lambda: check_slg_storage(trial, capacity, build, size, start, end,
                                                            run.get('work_cache_rows', 0),
                                                            run.get('event_work_marker_delta', False)))
        else:
            result['issues'].append('the Bot did not start a measurable workload')
    result['passed'] = not result['issues']
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--slg-size', choices=SLG_SIZES, required=True)
    args = parser.parse_args()
    with localcontext() as exact:
        exact.prec = 50
        result = verify_trial(args.root, args.slg_size)
    with args.output.open('x') as stream:
        json.dump(result, stream, indent=2, default=str)
        stream.write('\n')
    return int(not result['passed'])


if __name__ == '__main__':
    raise SystemExit(main())
