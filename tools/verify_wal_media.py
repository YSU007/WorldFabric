#!/usr/bin/env python3
"""Independently check fixed-offer WAL crossover evidence from capacity artifacts."""

import argparse
from collections import Counter, defaultdict
from decimal import Decimal, ROUND_CEILING, localcontext
from fractions import Fraction
import hashlib
import json
from pathlib import Path, PurePosixPath
import re

import etcd_compaction
import linux_io
from capacity_resources import ETCD_COMPACTION_HISTOGRAMS
from capacity_sample_window import RAW_RESOURCES
from motion_policy import (
    TICK_VELOCITY_WAIT_FIELD, TICK_VELOCITY_WAIT_FLAG, add_tick_velocity_wait_argument, tick_velocity_max_wait_ns,
)
from wal_media_experiment import (
    BTRFS_NOCOW_TREATMENT, ENTRYPOINT, MOUNTS, mmo_capacity_args, mmo_compaction_tuning,
    mmo_duration_seconds, mmo_setup_budget_seconds, validate_btrfs_nocow, validate_linux_io_mode, validate_mmo_motion_pages,
)
from worker_cadence import (
    BRACKETED_FAILURES_FIELD, COMPACT_GUARD_REUSE_KINDS, CONSERVATIVE_HZ_FIELD, MOTION_TICK_VELOCITY_OUTCOMES,
    POSSIBLE_FAILURES_FIELD, SAMPLE_WINDOW_FIELD,
)


ARMS = ('A1', 'B1', 'B2', 'A2')
NS = 1_000_000_000
VOTERS = {f'capacity-{i}' for i in range(3)}
HISTOGRAMS = {
    'wal_fsync': 'etcd_disk_wal_fsync_duration_seconds',
    'backend_commit': 'etcd_disk_backend_commit_duration_seconds',
}
ROLE_SERIES = ('etcd_server_has_leader', 'etcd_server_is_leader',
               'etcd_server_leader_changes_seen_total', 'process_start_time_seconds')
P99 = ('p99', 99, 100)
COMPACTION_QUANTILES = (('p50', 1, 2), P99, ('p99_9', 999, 1000))
COMPACTION_SLICE_NS = 60 * NS
COMPACTION_MAX_SLICES = 30


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def read(path):
    return json.loads(path.read_text(), parse_float=Decimal)


def rows(path):
    with path.open() as source:
        for line in source:
            yield json.loads(line, parse_float=Decimal)


def decimal(value):
    result = Decimal(value)
    require(result.is_finite() and result >= 0, f'invalid numeric sample {value!r}')
    return result


def count(value):
    result = decimal(value)
    require(result == result.to_integral_value(), f'invalid counter {value!r}')
    return int(result)


def checked_ratio(numerator, denominator):
    require(denominator > 0, 'nonpositive denominator')
    primary = Decimal(numerator) / denominator
    ratio = Fraction(numerator) / denominator
    independent = Decimal(ratio.numerator) / ratio.denominator
    require(primary == independent, 'independent rational ratio disagrees')
    return primary


def delta(values, label):
    change = values[-1] - values[0]
    increments = [end - start for start, end in zip(values, values[1:])]
    require(change >= 0 and all(step >= 0 for step in increments) and sum(increments) == change,
            f'{label} reset or precision loss')
    return change


def midpoint(sample):
    start, end = sample['started_monotonic_ns'], sample['ended_monotonic_ns']
    require(0 < start <= end, 'invalid scrape monotonic clock')
    return (start + end) // 2


def in_window(sample, start, end):
    return start <= sample['started_unix_ns'] <= sample['ended_unix_ns'] <= end


def motion_marker_samples(selected, worker):
    counts = ('attempted_reads', 'proved_reads', 'fallback_reads', 'changed_rows', 'full_rows')
    groups = [row.get('work_tick_marker_delta') for row in selected]
    if all(group is None for group in groups):
        return {}
    require(all(isinstance(group, dict) and all(type(group.get(key)) is int and group[key] >= 0
                                                for key in counts) for group in groups),
            f'{worker} missing or invalid motion marker counter')
    return {key: delta([group[key] for group in groups], f'{worker} motion marker {key}') for key in counts}


def optional_motion_samples(selected, worker, metric, counts, label=None):
    label = label or metric
    groups = [row.get(metric) for row in selected]
    first = next((i for i, group in enumerate(groups) if group is not None), len(groups))
    require(all(isinstance(group, dict) and all(type(group.get(key)) is int and group[key] >= 0
                                                for key in counts) for group in groups[first:]),
            f'{worker} missing or invalid {label} counter')
    return {key: delta([0] * first + [group[key] for group in groups[first:]], f'{worker} {label} {key}')
            for key in counts}


def motion_prefetch_samples(selected, worker):
    return optional_motion_samples(selected, worker, 'work_tick_marker_prefetch',
                                   ('attempted_reads', 'requested_rows', 'reused_rows'), 'motion prefetch')


def compact_prelock_samples(selected, worker):
    phases = ('read', 'adopted', 'fallback', 'hold')
    groups = [row.get('sticky_motion_prelock') for row in selected]
    if all(group is None for group in groups):
        return {phase: 0 for phase in phases}
    for group in groups:
        require(isinstance(group, dict) and all(
            isinstance(group.get(phase), dict) and type(group[phase].get('count')) is int and group[phase]['count'] >= 0
            for phase in phases
        ), f'{worker} missing or invalid compact prelock histogram')
    return {phase: delta([group[phase]['count'] for group in groups], f'{worker} prelock {phase}')
            for phase in phases}


def worker_samples(capacity, start, end, cadence, worker_count, *, verify_handoffs=False, sample_window=None):
    recorded = cadence['workers']
    expected = {f'node-{i}' for i in range(worker_count)}
    require(set(recorded) == expected, 'cadence summary is missing expected Workers')
    require(cadence.get(SAMPLE_WINDOW_FIELD) == (None if sample_window is None else sample_window.manifest()),
            'Worker cadence sample window differs from the clock evidence')
    by_worker = defaultdict(list)
    possible_by_worker = defaultdict(list)
    for row in rows(capacity / 'worker-ticks.jsonl'):
        if sample_window is None:
            contained = in_window(row, start, end)
        else:
            if not sample_window.overlaps(row):
                continue
            require('error' not in row, f"Worker scrape failed in the possible workload window: {row.get('error')}")
            require(row['worker'] in expected, 'unexpected Worker in the possible workload window')
            possible_by_worker[row['worker']].append(row)
            contained = sample_window.contains(row)
        if contained:
            require('error' not in row, f"Worker scrape failed: {row.get('error')}")
            by_worker[row['worker']].append(row)
    require(set(by_worker) == expected, 'raw coverage is missing expected Workers')
    stats = {}
    for worker in sorted(by_worker):
        selected, reference = by_worker[worker], recorded[worker]
        require(reference['status'] == 'measured' and reference['scrape_errors'] == 0 and
                len(selected) >= 2 and len(selected) == reference['samples'], f'{worker} incomplete cadence evidence')
        mids = [midpoint(row) for row in selected]
        elapsed = delta(mids, worker + ' scrape time')
        require(all(x < y for x, y in zip(mids, mids[1:])) and elapsed == reference['covered_ns'],
                f'{worker} invalid scrape cadence')
        attempts = [count(row['attempts']) for row in selected]
        failures = [count(row['failures']) for row in selected]
        motion = [count(row['motion_batches']['rows_acknowledged']) for row in selected]
        committed = [a - f for a, f in zip(attempts, failures, strict=True)]
        attempt_count, failure_count, motion_count = (delta(value, worker) for value in (attempts, failures, motion))
        successes = delta(committed, worker + ' successful Tick')
        require(successes == attempt_count - failure_count and committed[0] >= 0 and
                (attempt_count, failure_count, successes) ==
                (reference['attempts'], reference['failures'], reference['successes']), f'{worker} counter disagreement')
        hz = checked_ratio(successes * NS, elapsed)
        require(abs(hz - reference['success_hz']) <= Decimal('1e-12'), f'{worker} Tick rate disagrees with recorded summary')
        causal = {}
        if sample_window is not None:
            possible = possible_by_worker[worker]
            possible_attempts = [count(row['attempts']) for row in possible]
            possible_failures = [count(row['failures']) for row in possible]
            possible_times = [midpoint(row) for row in possible]
            require(all(a >= f for a, f in zip(possible_attempts, possible_failures, strict=True)) and
                    all(x < y for x, y in zip(possible_times, possible_times[1:])),
                    f'{worker} invalid possible-window samples')
            delta(possible_attempts, worker + ' possible Tick attempts')
            require(delta(possible_failures, worker + ' possible Tick failures') ==
                    reference[POSSIBLE_FAILURES_FIELD] == failure_count == 0,
                    f'{worker} Tick failures in the possible workload window')
            conservative = checked_ratio(successes * NS, end - start)
            require(abs(conservative - reference[CONSERVATIVE_HZ_FIELD]) <= Decimal('1e-12'),
                    f'{worker} full-window Tick rate disagrees with recorded summary')
            causal = {CONSERVATIVE_HZ_FIELD: conservative, POSSIBLE_FAILURES_FIELD: 0,
                      'sample_time_basis': 'windows_monotonic_since_guaranteed_start'}
        identities, handoff_bounds, failure_bounds = [], [], []
        for when in ('before', 'after'):
            file = capacity / f"worker-{worker.removeprefix('node-')}-{when}.prom"
            metrics = file.read_text().splitlines()
            matches = [line for line in metrics if line.startswith('dwe_world_worker_info{')]
            require(len(matches) == 1 and f'node="{worker}"' in matches[0] and 'incarnation="' in matches[0],
                    f'{worker} missing incarnation in {when} scrape')
            identities.append(matches[0])
            if sample_window is not None:
                prefix = 'dwe_world_tick_failures_total '
                values = [line.removeprefix(prefix) for line in metrics if line.startswith(prefix)]
                require(len(values) == 1, f'{worker} missing or duplicate Tick failure counter in {when} snapshot')
                failure_bounds.append(count(values[0]))
            if verify_handoffs:
                prefix = 'dwe_world_handoffs_total '
                samples = [line.removeprefix(prefix) for line in metrics if line.startswith(prefix)]
                require(len(samples) == 1, f'{worker} missing or duplicate automatic handoff counter in {when} scrape')
                handoff_bounds.append(count(samples[0]))
        require(identities[0] == identities[1], f'{worker} reattached during workload')
        if sample_window is not None:
            bracketed_failures = delta([failure_bounds[0], *possible_failures, failure_bounds[1]],
                                       worker + ' bracketed Tick failures')
            require(bracketed_failures == reference[BRACKETED_FAILURES_FIELD] == 0,
                    f'{worker} Tick failures in the bracketed workload window')
            causal[BRACKETED_FAILURES_FIELD] = bracketed_failures
        stats[worker] = {
            'covered_ns': elapsed, 'coverage': checked_ratio(elapsed, end - start),
            'identity_series': identities[0],
            'attempts': attempt_count, 'failures': failure_count, 'successes': successes,
            'success_hz': hz, 'motion_rows_acknowledged': motion_count,
            'samples': [[*relative_interval(r, start, sample_window), mids[i] - mids[0],
                         attempts[i], failures[i], motion[i]] for i, r in enumerate(selected)],
            **causal,
        }
        if verify_handoffs:
            handoffs = [row.get('scalar_handoffs', {}).get('attempts') for row in selected]
            require(all(type(value) is int and value >= 0 for value in handoffs),
                    f'{worker} missing or invalid automatic handoff counter')
            # This source counter already includes every participant of a
            # batched handoff as well as individual handoff attempts.
            stats[worker]['automatic_handoff_attempts_in_window'] = delta(handoffs, worker + ' in-window handoffs')
            stats[worker]['automatic_handoff_attempts'] = delta(
                [handoff_bounds[0], *handoffs, handoff_bounds[1]], worker + ' bracketed automatic handoffs')
            stats[worker]['motion_markers'] = motion_marker_samples(selected, worker)
            stats[worker]['motion_prefetch'] = motion_prefetch_samples(selected, worker)
            base_hints = optional_motion_samples(selected, worker, 'work_tick_compact_base_hints',
                                                ('attempted_reads', 'fallback_reads', 'reused_rows'))
            if base_hints['attempted_reads']:
                stats[worker]['compact_base_hints'] = base_hints
            fusion = optional_motion_samples(selected, worker, 'compact_read_fusion', ('attempted', 'used', 'fallback'))
            if fusion['attempted']:
                stats[worker]['compact_read_fusion'] = fusion
            prelock = compact_prelock_samples(selected, worker)
            if prelock['read']:
                stats[worker]['compact_prelock'] = prelock
            guard_metric = 'motion_page_guard_batches'
            if any(guard_metric in row for row in selected):
                require(guard_metric in selected[0], f'{worker} missing initial {guard_metric} counters')
                guards = optional_motion_samples(selected, worker, guard_metric, ('attempted', 'applied', 'fallback'))
                if any(guards.values()):
                    stats[worker][guard_metric] = guards
            for metric, fields in (('compact_guard_reuse', COMPACT_GUARD_REUSE_KINDS),
                                   ('motion_tick_velocity', MOTION_TICK_VELOCITY_OUTCOMES),
                                   ('compact_guard_rebase', ('rebased_rows',)),
                                   ('worker_tick_catchup', ('retained', 'skipped'))):
                if any(metric in row for row in selected):
                    require(isinstance(selected[0].get(metric), dict), f'{worker} missing initial {metric} counters')
                    stats[worker][metric] = optional_motion_samples(selected, worker, metric, fields)
    return stats


def hist_snapshot(series, stem):
    prefix = stem + '_bucket{le="'
    buckets = {}
    for key, value in series.items():
        if key.startswith(stem + '_bucket'):
            require(key.startswith(prefix) and key.endswith('"}'), f'invalid bucket field {key}')
            bound = Decimal(key[len(prefix):-2])
            require((bound.is_finite() and bound > 0 or bound == Decimal('Infinity')) and bound not in buckets,
                    f'invalid bucket bound {key}')
            buckets[bound] = count(value)
    bounds = sorted(buckets)
    counts = [buckets[x] for x in bounds]
    events = count(series[stem + '_count'])
    total = decimal(series[stem + '_sum'])
    require(len(bounds) >= 2 and not bounds[-1].is_finite() and counts[-1] == events and counts == sorted(counts),
            f'{stem} histogram has incomplete cumulative buckets')
    return bounds, counts, events, total


def percentile_bucket(bounds, cumulative, events, numerator, denominator):
    if not events:
        return None
    rank = (numerator * events + denominator - 1) // denominator
    independent = (Decimal(numerator * events) / denominator).to_integral_value(rounding=ROUND_CEILING)
    require(rank == independent, 'independent percentile rank calculation disagrees')
    selected = next(i for i, seen in enumerate(cumulative) if seen >= rank)
    remaining, previous = rank, 0
    for i, seen in enumerate(cumulative):
        remaining -= seen - previous
        previous = seen
        if remaining <= 0:
            require(i == selected, 'independent percentile bucket disagrees')
            break
    lower = bounds[selected - 1] if selected else Decimal(0)
    upper = bounds[selected] if bounds[selected].is_finite() else '+Inf'
    return [lower, upper]


def hist_summary(bounds, cumulative, events, total, *, unit='seconds', percentiles=(P99,)):
    require(cumulative == sorted(cumulative) and cumulative[-1] == events and (events > 0 or total == 0),
            'invalid histogram delta')
    return {'count': events, f'sum_{unit}': total,
            f'mean_{unit}': checked_ratio(total, events) if events else None,
            **{f'{label}_bucket_{unit}': percentile_bucket(bounds, cumulative, events, n, d)
               for label, n, d in percentiles},
            'bucket_deltas': [[str(bound) if bound.is_finite() else '+Inf', n]
                              for bound, n in zip(bounds, cumulative, strict=True)]}


def histogram(samples, stem, *, unit='seconds', percentiles=(P99,)):
    snapshots = [hist_snapshot(row['series'], stem) for row in samples]
    bounds = snapshots[0][0]
    require(all(item[0] == bounds for item in snapshots), f'{stem} changed bucket boundaries')
    for previous, following in zip(snapshots, snapshots[1:]):
        interval = [b - a for a, b in zip(previous[1], following[1], strict=True)]
        require(interval[0] >= 0 and interval == sorted(interval), f'{stem} reset or inconsistent bucket interval')
    cumulative = [delta([row[1][i] for row in snapshots], stem) for i in range(len(bounds))]
    events = delta([row[2] for row in snapshots], stem + ' count')
    total = delta([row[3] for row in snapshots], stem + ' sum')
    return {**hist_summary(bounds, cumulative, events, total, unit=unit, percentiles=percentiles),
            'first_count': snapshots[0][2], 'last_count': snapshots[-1][2],
            f'first_sum_{unit}': snapshots[0][3], f'last_sum_{unit}': snapshots[-1][3]}


def has_histogram(sample, stem):
    return any(key.startswith(stem + '_') for key in sample['series'])


def relative_interval(sample, start, sample_window):
    if sample_window is not None:
        return sample_window.relative_interval(sample)
    return sample['started_unix_ns'] - start, sample['ended_unix_ns'] - start


def compaction_window(samples, start, end, *, calibrated=False):
    selected = samples if calibrated else [
        sample for sample in samples if in_window(sample, start, end) and sample['started_unix_ns'] < end
    ]
    covered = midpoint(selected[-1]) - midpoint(selected[0]) if len(selected) >= 2 else 0
    cursors = [{key: row[key] for key in ('started_unix_ns', 'ended_unix_ns',
                                         'started_monotonic_ns', 'ended_monotonic_ns')}
               for row in (selected[0], selected[-1])] if selected else []
    metrics = {}
    for name, stem in ETCD_COMPACTION_HISTOGRAMS.items():
        present = sum(has_histogram(sample, stem) for sample in selected)
        if not present:
            metrics[name] = {'status': 'not_captured'}
        elif present != len(selected):
            metrics[name] = {'status': 'incomplete', 'samples_with_histogram': present}
        elif covered <= 0 or covered > end - start:
            metrics[name] = {'status': 'insufficient_coverage'}
        else:
            try:
                metrics[name] = {'status': 'measured', **histogram(
                    selected, stem, unit='milliseconds', percentiles=COMPACTION_QUANTILES)}
            except (ValueError, KeyError, ArithmeticError, TypeError) as err:
                metrics[name] = {'status': 'invalid', 'issue': str(err)}
    return {'window_unix_ns': [start, end], 'samples': len(selected), 'covered_ns': covered,
            'coverage': checked_ratio(covered, end - start), 'scrape_cursors': cursors, 'histograms': metrics}


def compaction_evidence(by_voter, start, end, *, calibrated=False):
    stems = ETCD_COMPACTION_HISTOGRAMS.values()
    if not any(has_histogram(sample, stem) for samples in by_voter.values() for sample in samples for stem in stems):
        return None
    slice_starts = range(start, end, COMPACTION_SLICE_NS)
    sliced = not calibrated and end - start <= COMPACTION_MAX_SLICES * COMPACTION_SLICE_NS
    return {
        'unit': 'milliseconds',
        'basis': ('first_to_last_guaranteed_scrape_per_voter' if calibrated
                  else 'first_to_last_fully_contained_scrape_per_voter'),
        'event_scope': 'histogram observations between scrape cursors; compaction may begin earlier',
        'slice_ns': COMPACTION_SLICE_NS,
        'slice_status': ('no_causal_subwindow_mapping' if calibrated else
                         'available' if sliced else 'window_exceeds_slice_limit'),
        'voters': {voter: {
            'full_window': compaction_window(samples, start, end, calibrated=calibrated),
            'slices': [compaction_window(samples, left, min(left + COMPACTION_SLICE_NS, end))
                       for left in slice_starts] if sliced else [],
        } for voter, samples in sorted(by_voter.items())},
    }


def calibrated_resource_rows(capacity, manifest, sample_window):
    require(manifest.get('raw_file') == RAW_RESOURCES, 'missing native resource capture')
    source = capacity / RAW_RESOURCES
    with source.open('rb') as stream:
        require(hashlib.file_digest(stream, 'sha256').hexdigest() == manifest.get('raw_sha256'),
                'native resource capture digest differs from the manifest')
    definite, possible = [], []
    received = 0
    for row in rows(source):
        received += 1
        if sample_window.overlaps(row):
            possible.append(row)
        if sample_window.contains(row):
            definite.append(row)
    require(received == manifest['received'] and
            list(rows(capacity / 'resource-samples.jsonl')) == definite,
            'selected resource samples differ from the native capture')
    require(sum('error' in row for row in possible) == manifest['possible_window_errors'] == 0 and
            sum(len(row.get('missing', ())) for row in possible) ==
            manifest['possible_window_missing_process_observations'] == 0,
            'resource sampling error in the possible workload window')
    return definite, possible


def storage_samples(capacity, start, end, *, allow_partial_process=False, sample_window=None):
    manifest = read(capacity / 'resource-observation.json')
    require(manifest.get(SAMPLE_WINDOW_FIELD) == (None if sample_window is None else sample_window.manifest()),
            'resource sample window differs from the clock evidence')
    status = manifest['status']
    optional_process_loss = (allow_partial_process and status == 'partial' and
                             'process' in manifest['periods_ms'])
    marker = start if sample_window is None else sample_window.marker_unix_ns
    require((status == 'captured' or optional_process_loss) and not manifest['memory_budget_exhausted'] and
            (manifest['workload_started_unix_ns'], manifest['workload_ended_unix_ns']) == (start, end) and
            manifest['marker_unix_ns'] == marker, 'partial or inconsistent resource observation')
    by_voter = defaultdict(list)
    process_samples = []
    possible_by_voter = defaultdict(list)
    if sample_window is None:
        selected = rows(capacity / 'resource-samples.jsonl')
    else:
        selected, possible = calibrated_resource_rows(capacity, manifest, sample_window)
        for row in possible:
            if row['kind'] == 'etcd':
                possible_by_voter[row['name']].append(row)
        require(set(possible_by_voter) == VOTERS, 'possible resource window does not cover three voters')
    for row in selected:
        contained = sample_window is not None or in_window(row, start, end)
        if allow_partial_process and row['kind'] == 'process':
            require(contained, 'process sampling outside workload')
            process_samples.append(row)
        if row['kind'] != 'etcd':
            continue
        require('error' not in row and contained, 'etcd scrape error or outside workload')
        by_voter[row['name']].append(row)
    require(set(by_voter) == VOTERS, 'resource evidence does not cover three voters')
    result = {}
    for voter, samples in sorted(by_voter.items()):
        require(len(samples) >= 2 and len(samples) == manifest['coverage']['etcd'][voter], f'{voter} partial scrape coverage')
        mids = [midpoint(sample) for sample in samples]
        require(all(x < y for x, y in zip(mids, mids[1:])), f'{voter} unordered scrape times')
        elapsed = mids[-1] - mids[0]
        require(elapsed * 5 >= (end - start) * 4, f'{voter} scrape coverage below 80%')
        series = [tuple(decimal(r['series'][key]) for key in ROLE_SERIES) for r in samples]
        require(all(sample == series[0] for sample in series) and series[0][0] == 1 and series[0][1] in (0, 1),
                f'{voter} role, leadership or process changed during workload')
        if sample_window is not None:
            require(all(tuple(decimal(r['series'][key]) for key in ROLE_SERIES) == series[0]
                        for r in possible_by_voter[voter]), f'{voter} role changed in the possible workload window')
        result[voter] = {
            'role': 'leader' if series[0][1] else 'follower', 'covered_ns': elapsed,
            'role_samples': [[*relative_interval(r, start, sample_window), *state]
                             for r, state in zip(samples, series, strict=True)],
            'histograms': {name: histogram(samples, stem) for name, stem in HISTOGRAMS.items()},
        }
    leaders = [voter for voter, value in result.items() if value['role'] == 'leader']
    require(len(leaders) == 1, 'role series lacks one stable leader')
    evidence = {'leader': leaders[0], 'voters': result, 'role_columns': list(ROLE_SERIES),
                'process_limits': manifest['process_limits'], 'host': manifest['host']}
    if sample_window is not None:
        evidence[SAMPLE_WINDOW_FIELD] = sample_window.manifest()
        evidence['sample_time_basis'] = 'windows_monotonic_since_guaranteed_start'
    compaction = compaction_evidence(by_voter, start, end, calibrated=sample_window is not None)
    if compaction is not None:
        evidence['compaction'] = compaction
    if allow_partial_process:
        errors = Counter(row['error'] for row in process_samples if 'error' in row)
        missing = sum(len(row.get('missing', ())) for row in process_samples)
        present = Counter(
            process['name'] for row in process_samples if 'error' not in row for process in row['processes'])
        coverage = manifest['coverage']['process']
        require(set(present) <= set(coverage) and all(present[name] == value for name, value in coverage.items()) and
                sum(errors.values()) == manifest['in_window_errors'] and
                missing == manifest['missing_process_observations'] and
                sum(len(samples) for samples in by_voter.values()) + len(process_samples) == manifest['in_window'],
                'process sampling differs from the resource manifest')
        lost_process = bool(errors or missing or not all(coverage.values()))
        require(lost_process == optional_process_loss, 'resource status differs from verified process coverage')
        evidence['process_capture'] = {
            'status': status, 'rows': len(process_samples), 'errors': dict(errors), 'coverage': coverage,
            'missing_observations': missing,
            'sources': dict(Counter(row.get('sample_source', 'ps') for row in process_samples if 'error' not in row)),
        }
    return evidence


def check_cluster(capacity, layout, fixture, *, native_path=PurePosixPath):
    configured = layout['configured_members']
    peers = {member['peer'] for member in configured}
    require(len(configured) == len(peers) == 3 and {m['name'] for m in configured} == VOTERS,
            'etcd layout does not name three distinct voters')
    details, clusters, all_members = {}, set(), set()
    for member in configured:
        name = member['name']
        log, plain = [], []
        with (capacity / f'etcd-{name}.log').open() as stream:
            for line in stream:
                if re.match(r'^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} ', line):
                    plain.append(line.rstrip())
                else:
                    log.append(json.loads(line))
        start = [r for r in log if r['msg'] == 'starting local member']
        cfg = [r for r in log if r['msg'] == 'starting an etcd server']
        added = [r for r in log if r['msg'] == 'added member']
        require(len(start) == len(cfg) == 1 and len(added) == 3 and
                not any(r['msg'] in ('promoted member', 'removed member', 'updated member') for r in log),
                f'{name} restarted or changed membership')
        cluster, local = start[0]['cluster-id'], start[0]['local-member-id']
        require(all(r['cluster-id'] == cluster and r['local-member-id'] == local and
                    r['added-peer-is-learner'] is False and len(r['added-peer-peer-urls']) == 1 for r in added),
                f'{name} member journal disagrees with bootstrap')
        voters = {r['added-peer-id']: r['added-peer-peer-urls'][0] for r in added}
        require(set(voters.values()) == peers and voters.get(local) == member['peer'], f'{name} voter endpoints disagree')
        config = cfg[0]
        require(config['name'] == name and config['advertise-client-urls'] == [member['client']] and
                config['initial-cluster-state'] == 'new' and config['member-initialized'] is False,
                f'{name} initial launch no longer matches the planned cluster')
        wal = config['wal-dir']
        if not fixture:
            require(wal == member['wal_dir'] and native_path(wal).parent.parent == native_path(layout['wal_root']),
                    f'{name} actual WAL directory differs from planned layout')
            launch = [r['args'] for r in log if r['msg'] == 'Running: ']
            require(len(launch) == 1 and launch[0][launch[0].index('--wal-dir') + 1] == wal and
                    not any(arg.split('=', 1)[0] in ('--unsafe-no-fsync', '--config-file') for arg in launch[0]),
                    f'{name} launch did not retain the native WAL sync configuration')
            try:
                etcd_compaction.check_native_launch(launch[0], layout.get('compaction_tuning', {}))
            except ValueError as err:
                raise ValueError(f'{name}: {err}') from err
            backends = [r['path'] for r in log if r['msg'] == 'opened backend db']
            require(backends == [str(native_path(config['data-dir']) / 'member' / 'snap' / 'db')],
                    f'{name} actual backend file differs from the logged data directory')
        details[name] = {'member_id': local, 'voters': voters, 'wal_dir': wal, 'data_dir': config['data-dir'],
                         'etcd_version': config['etcd-version'], 'etcd_git_sha': config['git-sha'],
                         'plain_log_rows': plain}
        clusters.add(cluster)
        all_members.add(local)
    require(len(clusters) == 1 and len(all_members) == 3 and all(set(v['voters']) == all_members for v in details.values()),
            'etcd membership does not agree across processes')
    return {'cluster_id': next(iter(clusters)), 'members': details}


def check_workload(run, schedule, worker_count):
    key_fields = ('scenario', 'backend', 'distribution', 'simulation_mode', 'bounds', 'chunk_size', 'cells',
                  'world_nodes', 'ingress_endpoints', 'entities_requested', 'entities_spawned', 'observers', 'movers',
                  'batch_aoi', 'aoi_limit', 'parallelism', 'seed', 'tick_interval_ns', 'round_interval_ns',
                  'rounds_requested', 'rounds_completed', 'duration_requested_ns', 'paced')
    require(run['scenario'] == 'mmo' and run['world_nodes'] == worker_count and run['paced'] and
            run['entities_requested'] == run['entities_spawned'] and run['setup']['errors'] == 0,
            'MMO setup failed or differs from the planned Worker count')
    rounds = run['rounds_requested']
    require(rounds > 0 and run['rounds_completed'] == rounds and run['round_schedule'] ==
            {'started': rounds, 'missed': 0, 'interrupted': 0, 'overran_slot': 0}, 'fixed-offer rounds incomplete')
    schedule_keys = ('round_interval_ns', 'duration_requested_ns', 'rounds_requested', 'rounds_completed')
    require(not schedule['failures'] and all(run[key] == schedule[key] for key in schedule_keys) and
            all(schedule[key] == value for key, value in run['round_schedule'].items()), 'Bot schedule disagrees with raw run')
    workload = run['workload']
    operations = {key: {'attempts': row['attempts'], 'errors': row['errors']}
                  for key, row in workload['operations'].items()}
    expected_inputs = rounds * run['movers']
    require(operations['input']['attempts'] == expected_inputs ==
            schedule['expected_input_attempts'] == schedule['input_attempts'] == sum(run['movers'] for _ in range(rounds)),
            'input volume differs from exact offered rounds')
    require(sum(row['attempts'] for row in operations.values()) == workload['attempts'] and
            sum(row['errors'] for row in operations.values()) == workload['errors'] == 0,
            'operation totals disagree or the workload returned errors')
    return {**{key: run[key] for key in key_fields}, 'round_schedule': run['round_schedule'],
            'operations': operations, 'duration_ns': workload['elapsed_ns']}


def check_cross_10k_workload(run, workload, schedule, *, duration_seconds=None):
    duration = mmo_duration_seconds('durable-cross-10k', duration_seconds) * NS
    interval = 5 * NS
    rounds, partial = divmod(duration, interval)
    require(partial == 0, '10k MMO duration contains a partial offer slot')
    attempts = rounds * 1_000
    expected = {
        'scenario': 'mmo', 'backend': 'mesh', 'distribution': 'cross-all', 'simulation_mode': 'hybrid',
        'bounds': {'Min': {'X': 0, 'Y': 0}, 'Max': {'X': 4096, 'Y': 4096}}, 'chunk_size': 16,
        'cells': 8, 'world_nodes': 8, 'ingress_endpoints': 8, 'entities_requested': 10_000,
        'entities_spawned': 10_000, 'observers': 1_000, 'movers': 1_000, 'batch_aoi': True,
        'aoi_limit': 512, 'parallelism': 16, 'seed': 42, 'tick_interval_ns': 50_000_000,
        'round_interval_ns': interval, 'rounds_requested': rounds, 'rounds_completed': rounds,
        'duration_requested_ns': duration, 'duration_ns': duration, 'paced': True,
    }
    require(all(type(workload[key]) is type(value) and workload[key] == value for key, value in expected.items()) and
            schedule['max_allowed_start_lag_ms'] == 250 and
            0 <= schedule['max_start_lag_ns'] <= 250_000_000,
            'MMO report differs from the exact 10k fixed offer')
    setup = run['setup']['operations']
    require({name: (row['attempts'], row['errors']) for name, row in setup.items()} ==
            {'discover': (1, 0), 'join_player': (1_000, 0), 'spawn_npc': (9_000, 0)},
            'MMO setup operations differ from the exact 10k fixed offer')
    require(workload['operations'] == {
        'input': {'attempts': attempts, 'errors': 0}, 'observe': {'attempts': attempts, 'errors': 0},
        'profile_tick': {'attempts': rounds, 'errors': 0}, 'observation_frame': {'attempts': rounds, 'errors': 0},
    }, 'MMO input or observation operations differ from the exact 10k fixed offer')


def check_motion_page_report(run, compare, pages, marker_delta=False, base_hints=False, *,
                             compact_fusion=False, prelock_read=False, page_guards=False,
                             guard_reuse=False, tick_velocity=False, guarded_route_hint=False,
                             tick_velocity_max_wait_ms=0, guard_reuse_rebase=False, page_wire_v2=False):
    require(run.get('compare_motion_pages', False) is compare,
            'MMO motion page comparison mode differs from the verified offer')
    require(run.get('sticky_motion_pages', None if compare else False) is pages,
            'MMO compact motion page policy differs from the verified offer')
    require(run.get('sticky_motion_base_hints', False) is base_hints and (not base_hints or pages and marker_delta),
            'MMO compact base hint mode differs from the verified offer')
    require(run.get('sticky_motion_compact_read_fusion', False) is compact_fusion and
            (not compact_fusion or base_hints), 'MMO compact read fusion differs from the verified offer')
    require(run.get('sticky_motion_prelock_read', False) is prelock_read and
            (not prelock_read or pages and marker_delta), 'MMO compact prelock sampling differs from the verified offer')
    require(run.get('sticky_motion_page_guards', False) is page_guards and
            (not page_guards or compare and pages and marker_delta and not (compact_fusion or prelock_read)),
            'MMO compact motion page guard mode differs from the verified offer')
    require(run.get('sticky_motion_page_wire_v2', False) is page_wire_v2 and (not page_wire_v2 or page_guards),
            'MMO compact motion page wire v2 differs from the verified offer')
    require(run.get('sticky_motion_guard_reuse', False) is guard_reuse and
            (not guard_reuse or page_guards and base_hints), 'MMO compact guard reuse differs from the verified offer')
    require(run.get('sticky_motion_guard_reuse_rebase', False) is guard_reuse_rebase and
            (not guard_reuse_rebase or guard_reuse and tick_velocity),
            'MMO compact guard rebase differs from the verified offer')
    require(run.get('sticky_motion_tick_velocity', False) is tick_velocity and (not tick_velocity or page_guards),
            'MMO in-Tick velocity differs from the verified offer')
    require(run.get('sticky_motion_guarded_route_hint', False) is guarded_route_hint and
            (not guarded_route_hint or page_guards),
            'MMO guarded velocity route hint differs from the verified offer')
    wait_ns = tick_velocity_max_wait_ns(tick_velocity, tick_velocity_max_wait_ms)
    reported_wait = run.get(TICK_VELOCITY_WAIT_FIELD)
    require((type(reported_wait) is int and reported_wait == wait_ns) if wait_ns else TICK_VELOCITY_WAIT_FIELD not in run,
            'MMO in-Tick velocity max wait differs from the verified offer')
    if compare:
        require(run.get('sticky_motion_marker_delta', False) is marker_delta and (not marker_delta or pages),
                'MMO motion page comparison reported an unexpected marker-delta mode')
        motion_ack = run.get('durable_motion_ack_velocity', False)
        require(motion_ack is False or (pages and motion_ack is True),
                'MMO motion page comparison reported an incompatible acknowledgement mode')
        shortcuts = ('sticky_motion_marker_prefetch',
                     'fused_work_tick_read', 'revision_hinted_work_tick_read', 'durable_handoff_batch', 'durable_target_commit')
        require(all(run.get(option, False) is False for option in shortcuts),
                'MMO motion page comparison reported an incompatible shortcut')


def check_cross_10k_command(command, layout, run, sticky, *, marker_delta=False, marker_prefetch=False, base_hints=False,
                            compact_fusion=False, prelock_read=False, page_guards=False, page_wire_v2=False,
                            guard_reuse=False, guard_reuse_rebase=False, tick_velocity=False, guarded_route_hint=False,
                            tick_velocity_max_wait_ms=0, duration_seconds=None,
                            setup_budget_seconds=None, compare_motion_pages=False, sticky_motion_pages=False,
                            compaction_batch_limit=None, compaction_sleep_ms=None, linux_io_sample_ms=0):
    etcd_compaction.check_manifest(layout, etcd_compaction.tuning(compaction_batch_limit, compaction_sleep_ms))
    check_motion_page_report(run, compare_motion_pages, sticky_motion_pages, marker_delta, base_hints,
                             compact_fusion=compact_fusion, prelock_read=prelock_read, page_guards=page_guards,
                             guard_reuse=guard_reuse, tick_velocity=tick_velocity, guarded_route_hint=guarded_route_hint,
                             tick_velocity_max_wait_ms=tick_velocity_max_wait_ms, guard_reuse_rebase=guard_reuse_rebase,
                             page_wire_v2=page_wire_v2)
    leader_preference = run.get('etcd_leader_read_preference', False)
    motion_proof = run.get('durable_motion_ack_velocity', False)
    require(type(leader_preference) is bool and type(motion_proof) is bool,
            'invalid MMO leader-read or motion proof policy in the report')
    expected = mmo_capacity_args(
        'durable-cross-10k',
        retention_seconds=layout.get('auto_compaction', {}).get('retention_seconds'),
        quota_backend_bytes=layout.get('quota_backend_bytes'),
        etcd_leader_read_preference=leader_preference,
        durable_motion_ack_velocity=motion_proof,
        durable_sticky_ownership=sticky,
        sticky_motion_marker_delta=marker_delta,
        sticky_motion_marker_prefetch=marker_prefetch,
        sticky_motion_base_hints=base_hints, sticky_motion_compact_read_fusion=compact_fusion,
        sticky_motion_prelock_read=prelock_read, sticky_motion_page_guards=page_guards,
        sticky_motion_page_wire_v2=page_wire_v2,
        sticky_motion_guard_reuse=guard_reuse, sticky_motion_guard_reuse_rebase=guard_reuse_rebase,
        sticky_motion_tick_velocity=tick_velocity,
        sticky_motion_guarded_route_hint=guarded_route_hint,
        sticky_motion_tick_velocity_max_wait_ms=tick_velocity_max_wait_ms,
        duration_seconds=duration_seconds, setup_budget_seconds=setup_budget_seconds,
        compare_motion_pages=compare_motion_pages,
        sticky_motion_pages=sticky_motion_pages,
        compaction_batch_limit=compaction_batch_limit,
        compaction_sleep_ms=compaction_sleep_ms,
        linux_io_sample_ms=linux_io_sample_ms,
    )
    require(command.count('--output') == 1 and command[command.index('--output'):] == expected,
            'recorded process arguments differ from the selected 10k MMO fixture')


def check_motion_convergence_evidence(stats, *, base_hints=False, guard_reuse=False, tick_velocity=False,
                                      guard_reuse_rebase=False):
    evidence = {}
    for enabled, field, metric, counter in (
        (guard_reuse, 'sticky_motion_guard_reuse', 'compact_guard_reuse', 'full_samples'),
        (tick_velocity, 'sticky_motion_tick_velocity', 'motion_tick_velocity', 'committed'),
        (guard_reuse_rebase, 'sticky_motion_guard_reuse_rebase', 'compact_guard_rebase', 'rebased_rows'),
    ):
        counters = [worker[metric] for worker in stats.values() if metric in worker]
        require(len(counters) == (len(stats) if enabled else 0) and
                (not enabled or sum(row[counter] for row in counters) > 0), f'Worker counters do not corroborate {field}')
        if enabled:
            evidence[field] = True

    sampled_hints = [worker['compact_base_hints'] for worker in stats.values() if 'compact_base_hints' in worker]
    if base_hints and guard_reuse and not sampled_hints:
        # A complete guard proof can serve the entire window, bypassing the
        # configured per-base revision hints for every sample.
        evidence['compact_base_hint_evidence'] = 'guarded_full_sample'
    else:
        require(bool(sampled_hints) == base_hints and
                (not sampled_hints or sum(row['reused_rows'] for row in sampled_hints) > 0),
                'Worker counters do not corroborate the selected compact base hint policy')
    if base_hints:
        evidence['sticky_motion_base_hints'] = True
    return evidence


def check_cross_10k_movement(stats, motion_rows, sticky):
    require(motion_rows > 0, 'MMO workload acknowledged no canonical motion')
    handoffs = sum(worker['automatic_handoff_attempts'] for worker in stats.values())
    if sticky:
        require(handoffs == 0, 'sticky MMO performed an automatic authority handoff')
    else:
        require(handoffs > 0, 'coupled MMO attempted no automatic authority handoffs')
    return handoffs


def check_gate(stats, gate, exit_code):
    threshold = decimal(gate['min_success_hz'])
    coverage = decimal(gate['min_coverage'])
    require(threshold == 18 and coverage > 0 and all(v['coverage'] >= coverage for v in stats.values()),
            'capacity gate changed or Worker evidence is incomplete')
    below = {worker for worker, value in stats.items() if value['success_hz'] < threshold}
    failures = gate['failures']
    require(len(failures) == len(below) and {line.partition(':')[0] for line in failures} == below and
            all('successful Tick Hz below' in line for line in failures), 'capacity gate failed for an unverified reason')
    require(exit_code == int(bool(below)), 'process status disagrees with the verified Tick gate')
    return {'exit': exit_code, 'minimum_hz': threshold, 'below_minimum': sorted(below), 'reported_failures': failures}


def command_shape(trial, arm, mounts, build, *, btrfs_nocow=False):
    command = read(trial / 'command.json')
    require(command[:2] == ['docker', 'run'] and command[command.index('--network') + 1] == 'none' and
            build['images']['python'] in command and f"TMPDIR={mounts['backend_mount']}" in command,
            'unexpected Docker runtime or backend configuration')
    i = command.index('capacity')
    treatment = BTRFS_NOCOW_TREATMENT if btrfs_nocow else ('memory' if arm.startswith('B') else 'disk')
    require(command[i + 1] == treatment, 'unexpected treatment command')
    if btrfs_nocow:
        require(command[i - 1] == ENTRYPOINT, 'NOCOW command did not initialize the two fixture volumes')
    workload = command[i + 2:]
    require(workload[workload.index('--etcd-members') + 1] == '3' and
            workload[workload.index('--etcd-wal-root') + 1] == mounts['wal_mount'] and
            '--unsafe-no-fsync' not in command, 'workload command does not use the explicit three-voter WAL fixture')
    prefix = command[:i]
    prefix[prefix.index('--name') + 1] = '<instance>'
    for j, token in enumerate(prefix[:-1]):
        if token != '--mount':
            continue
        options = dict(part.partition('=')[::2] for part in prefix[j + 1].split(','))
        destination = options.get('dst')
        if btrfs_nocow and destination in (mounts['wal_mount'], mounts['backend_mount']):
            suffix = 'wal' if destination == mounts['wal_mount'] else 'data'
            instance = command[command.index('--name') + 1]
            require(re.fullmatch(r'dwe-wal-[0-9a-f]{32}', instance) is not None and
                    options == {'type': 'volume', 'src': f'{instance}-{suffix}', 'dst': destination,
                                'volume-nocopy': ''}, 'NOCOW command did not use newly allocated fixture volumes')
        if destination == mounts['wal_mount']:
            require(options['type'] == ('tmpfs' if arm.startswith('B') else 'volume'), 'unexpected Docker WAL mount type')
            prefix[j + 1] = '<WAL treatment>'
        elif destination in ('/evidence', mounts['backend_mount']):
            require(options['type'] == ('bind' if destination == '/evidence' else 'volume'), 'unexpected backend/evidence mount type')
            prefix[j + 1] = f'<case path>:{destination}'
    require('<WAL treatment>' in prefix and f"<case path>:{mounts['backend_mount']}" in prefix,
            'Docker command lacks separately mounted WAL and backend')
    return prefix + workload


def check_nocow_mounts(mounts, enabled):
    if not enabled:
        require('btrfs_nocow' not in mounts, 'unexpected NOCOW fixture metadata')
        return
    require(mounts['wal_fs'] == mounts['backend_fs'] == 'btrfs', 'NOCOW fixture needs two Btrfs volumes')
    observed = mounts.get('btrfs_nocow')
    require(isinstance(observed, dict) and set(observed) == {'wal', 'backend'}, 'missing NOCOW volume evidence')
    for role, flags in observed.items():
        require(isinstance(flags, dict) and set(flags) == {'root_flags', 'child_flags', 'file_flags'} and
                all(isinstance(value, str) and re.fullmatch(r'[A-Za-z-]+', value) and 'C' in value
                    for value in flags.values()), f'{role} volume has incomplete NOCOW flag inheritance')


def check_mounts(trial, arm, layout, membership, build, *, btrfs_nocow=False):
    mounts = read(trial / 'storage-layout.json')
    require(type(mounts['wal_bytes']) is int and mounts['wal_bytes'] > 0 and
            isinstance(mounts['wal_fs'], str) and isinstance(mounts['backend_fs'], str) and
            mounts['wal_fs'] and mounts['backend_fs'], 'missing actual storage filesystem metadata')
    require((mounts['wal_fs'] == 'tmpfs') == arm.startswith('B') and mounts['backend_fs'] != 'tmpfs',
            'WAL or backend filesystem does not match treatment')
    check_nocow_mounts(mounts, btrfs_nocow)
    if btrfs_nocow:
        require((trial.parent / 'fixture/mounts.py').read_text() == MOUNTS,
                'NOCOW mount initializer differs from the identified fixture')
    wal_mount, backend_mount = (PurePosixPath(mounts[key]) for key in ('wal_mount', 'backend_mount'))
    require(wal_mount == PurePosixPath(layout['wal_root']) and wal_mount != backend_mount and
            all(backend_mount in PurePosixPath(m['data_dir']).parents for m in membership['members'].values()),
            'logged etcd data directories do not match the explicit WAL and backend mounts')
    return mounts, command_shape(trial, arm, mounts, build, btrfs_nocow=btrfs_nocow)


def read_trial(root, arm, build, fixture, worker_count, *, cross_10k=False, durable_sticky_ownership=False,
               sticky_motion_marker_delta=False, sticky_motion_marker_prefetch=False, sticky_motion_base_hints=False,
               sticky_motion_compact_read_fusion=False, sticky_motion_prelock_read=False, sticky_motion_page_guards=False,
               sticky_motion_page_wire_v2=False, sticky_motion_guard_reuse=False, sticky_motion_guard_reuse_rebase=False,
               sticky_motion_tick_velocity=False, sticky_motion_guarded_route_hint=False,
               sticky_motion_tick_velocity_max_wait_ms=0,
               mmo_duration=None, mmo_setup_budget=None, compare_motion_pages=False, sticky_motion_pages=False,
               compaction_batch_limit=None, compaction_sleep_ms=None, btrfs_nocow=False, linux_io_sample_ms=0):
    mode = 'durable-cross-10k' if cross_10k else None
    validate_btrfs_nocow(btrfs_nocow, None if fixture else mode, (arm,))
    expected_duration = mmo_duration_seconds(mode, mmo_duration)
    mmo_setup_budget_seconds(mode, mmo_setup_budget)
    compaction = mmo_compaction_tuning(mode, compaction_batch_limit, compaction_sleep_ms)
    validate_linux_io_mode(linux_io_sample_ms, mode)
    validate_mmo_motion_pages(mode, sticky=durable_sticky_ownership, compare=compare_motion_pages, pages=sticky_motion_pages,
                              marker_delta=sticky_motion_marker_delta, marker_prefetch=sticky_motion_marker_prefetch,
                              base_hints=sticky_motion_base_hints, compact_fusion=sticky_motion_compact_read_fusion,
                              prelock_read=sticky_motion_prelock_read, page_guards=sticky_motion_page_guards,
                              guard_reuse=sticky_motion_guard_reuse, tick_velocity=sticky_motion_tick_velocity,
                              guarded_route_hint=sticky_motion_guarded_route_hint,
                              tick_velocity_max_wait_ms=sticky_motion_tick_velocity_max_wait_ms,
                              guard_reuse_rebase=sticky_motion_guard_reuse_rebase,
                              page_wire_v2=sticky_motion_page_wire_v2)
    if cross_10k:
        require(not fixture and worker_count == 8, '10k MMO verification requires a native fixture with eight Workers')
    trial = root / arm
    capacity = trial / 'capacity' / f'mmo-{worker_count}'
    run = read(capacity / 'report.json')
    require(run['git_commit'] == build['commit'] and run['git_modified'] is False and
            (fixture or run['os'] == 'linux'), 'run differs from the identified build or target OS')
    require(run.get('durable_sticky_ownership', False) is durable_sticky_ownership,
            'MMO authority placement mode differs from the verified offer')
    require(run.get('sticky_motion_marker_delta', False) is sticky_motion_marker_delta,
            'MMO marker delta mode differs from the verified offer')
    require(run.get('sticky_motion_marker_prefetch', False) is sticky_motion_marker_prefetch,
            'MMO marker prefetch mode differs from the verified offer')
    check_motion_page_report(run, compare_motion_pages, sticky_motion_pages, sticky_motion_marker_delta, sticky_motion_base_hints,
                             compact_fusion=sticky_motion_compact_read_fusion, prelock_read=sticky_motion_prelock_read,
                             page_guards=sticky_motion_page_guards, guard_reuse=sticky_motion_guard_reuse,
                             tick_velocity=sticky_motion_tick_velocity, guarded_route_hint=sticky_motion_guarded_route_hint,
                             tick_velocity_max_wait_ms=sticky_motion_tick_velocity_max_wait_ms,
                             guard_reuse_rebase=sticky_motion_guard_reuse_rebase,
                             page_wire_v2=sticky_motion_page_wire_v2)
    schedule = read(capacity / 'bot-schedule.json')
    workload = check_workload(run, schedule, worker_count)
    if cross_10k:
        check_cross_10k_workload(run, workload, schedule, duration_seconds=expected_duration)
    start, end = run['workload_started_unix_ns'], run['workload_ended_unix_ns']
    expected_window = expected_duration * NS if cross_10k else workload['duration_ns']
    require(0 < start < end and expected_window == end - start, 'workload wall window disagrees with duration')
    cadence = read(capacity / 'worker-cadence.json')
    require((cadence['workload_started_unix_ns'], cadence['workload_ended_unix_ns'], cadence['workload_ns']) ==
            (start, end, end - start), 'Worker cadence belongs to a different workload window')
    if cross_10k:
        require(cadence['gate']['min_coverage'] == Decimal('0.8') and cadence['sample_interval_ms'] == 250,
                'standard MMO cadence sampling configuration changed')
    stats = worker_samples(capacity, start, end, cadence, worker_count, verify_handoffs=cross_10k)
    gate = check_gate(stats, cadence['gate'], int((trial / 'capacity.exit').read_text()))
    layout = read(capacity / 'etcd-layout.json')
    etcd_compaction.check_manifest(layout, compaction)
    membership = check_cluster(capacity, layout, fixture)
    storage = storage_samples(capacity, start, end)
    mounts, command = (None, None) if fixture else check_mounts(trial, arm, layout, membership, build,
                                                               btrfs_nocow=btrfs_nocow)
    if cross_10k:
        check_cross_10k_command(command, layout, run, durable_sticky_ownership, marker_delta=sticky_motion_marker_delta,
                               marker_prefetch=sticky_motion_marker_prefetch, duration_seconds=expected_duration,
                               base_hints=sticky_motion_base_hints, setup_budget_seconds=mmo_setup_budget,
                               compact_fusion=sticky_motion_compact_read_fusion, prelock_read=sticky_motion_prelock_read,
                               page_guards=sticky_motion_page_guards, page_wire_v2=sticky_motion_page_wire_v2,
                               guard_reuse=sticky_motion_guard_reuse,
                               guard_reuse_rebase=sticky_motion_guard_reuse_rebase,
                               tick_velocity=sticky_motion_tick_velocity, guarded_route_hint=sticky_motion_guarded_route_hint,
                               tick_velocity_max_wait_ms=sticky_motion_tick_velocity_max_wait_ms,
                               compare_motion_pages=compare_motion_pages, sticky_motion_pages=sticky_motion_pages,
                               compaction_batch_limit=compaction_batch_limit, compaction_sleep_ms=compaction_sleep_ms,
                               linux_io_sample_ms=linux_io_sample_ms)
    elif command is not None:
        sticky_flags = {'--durable-sticky-ownership', '--sticky-motion-marker-delta', '--sticky-motion-marker-prefetch',
                        '--compare-motion-pages', '--sticky-motion-pages', '--sticky-motion-base-hints',
                        '--sticky-motion-compact-read-fusion', '--sticky-motion-prelock-read', '--sticky-motion-page-guards',
                        '--sticky-motion-page-wire-v2', '--sticky-motion-guard-reuse', '--sticky-motion-guard-reuse-rebase',
                        '--sticky-motion-tick-velocity', '--sticky-motion-guarded-route-hint',
                        TICK_VELOCITY_WAIT_FLAG}
        require(not sticky_flags.intersection(command),
                'sticky MMO command requires durable-cross-10k verification')
        require(not etcd_compaction.has_capacity_args(command),
                'etcd compaction tuning requires durable-cross-10k verification')
    slowest = min(stats, key=lambda name: stats[name]['success_hz'])
    motion_rows = sum(value['motion_rows_acknowledged'] for value in stats.values())
    require(motion_rows == sum(sample['samples'][-1][-1] for sample in stats.values()) -
            sum(sample['samples'][0][-1] for sample in stats.values()), 'aggregate acknowledged motion rows disagree')
    if cross_10k:
        marker_attempts = sum(value['motion_markers'].get('attempted_reads', 0) for value in stats.values())
        require((marker_attempts > 0) == sticky_motion_marker_delta and
                (not sticky_motion_marker_delta or all('full_rows' in value['motion_markers'] for value in stats.values())),
                'Worker marker delta counters do not corroborate the selected marker policy')
        prefetch_attempts = sum(value['motion_prefetch']['attempted_reads'] for value in stats.values())
        reused = sum(value['motion_prefetch']['reused_rows'] for value in stats.values())
        require((prefetch_attempts > 0) == sticky_motion_marker_prefetch and
                (reused > 0) == sticky_motion_marker_prefetch,
                'Worker counters do not corroborate the selected marker prefetch policy')
        movement = {'durable_sticky_ownership': durable_sticky_ownership,
                    'sticky_motion_marker_delta': sticky_motion_marker_delta,
                    'sticky_motion_marker_prefetch': sticky_motion_marker_prefetch,
                    'automatic_handoff_attempts': check_cross_10k_movement(stats, motion_rows, durable_sticky_ownership)}
        movement.update(check_motion_convergence_evidence(stats, base_hints=sticky_motion_base_hints,
                                                          guard_reuse=sticky_motion_guard_reuse,
                                                          tick_velocity=sticky_motion_tick_velocity,
                                                          guard_reuse_rebase=sticky_motion_guard_reuse_rebase))
        for enabled, field, metric, counter in (
            (sticky_motion_compact_read_fusion, 'sticky_motion_compact_read_fusion', 'compact_read_fusion', 'used'),
            (sticky_motion_prelock_read, 'sticky_motion_prelock_read', 'compact_prelock', 'adopted'),
            (sticky_motion_page_guards, 'sticky_motion_page_guards', 'motion_page_guard_batches', 'applied'),
        ):
            counters = [value[metric] for value in stats.values() if metric in value]
            require(bool(counters) == enabled and (not counters or sum(row[counter] for row in counters) > 0),
                    f'Worker counters do not corroborate {field}')
            if enabled:
                movement[field] = True
        if sticky_motion_page_wire_v2:
            movement['sticky_motion_page_wire_v2'] = True
        if sticky_motion_tick_velocity_max_wait_ms:
            movement[TICK_VELOCITY_WAIT_FIELD] = run[TICK_VELOCITY_WAIT_FIELD]
        if sticky_motion_guarded_route_hint:
            movement['sticky_motion_guarded_route_hint'] = True
            if 'http' in run:
                movement['guarded_route_http'] = run['http']
        if compare_motion_pages:
            movement.update(compare_motion_pages=True, sticky_motion_pages=sticky_motion_pages)
        if compaction:
            movement['etcd_compaction_tuning'] = compaction
    else:
        movement = {}
    if linux_io_sample_ms:
        storage['linux_io'] = linux_io.verify_observation(capacity, start, end, linux_io_sample_ms)
    input_latency = run['workload']['operations']['input']['latency_ns']
    quantiles = [input_latency[key] for key in ('p50', 'p95', 'p99', 'p99_9', 'max')]
    require(all(type(value) is int and value >= 0 for value in quantiles) and quantiles == sorted(quantiles),
            'input latency quantiles are inconsistent')
    return {'window_unix_ns': [start, end], 'workload': workload, 'workers': stats,
            'slowest_worker': slowest, 'slowest_hz': stats[slowest]['success_hz'], 'motion_rows_acknowledged': motion_rows,
            'input_latency_ns': input_latency, 'input_p99_ns': input_latency['p99'], 'gate': gate,
            'membership': membership, 'storage': storage, 'mounts': mounts, 'sample_interval_ms': cadence['sample_interval_ms'],
            'command': command, **movement,
            'runtime': {key: run[key] for key in ('go_version', 'os', 'architecture', 'logical_cpus', 'gomaxprocs')}}


def verify_build(root, build, fixture):
    expected = {'bot', 'worldd'} if fixture else {'bot', 'worldd', 'etcd'}
    require(re.fullmatch(r'[0-9a-f]{40}', build['commit']) is not None and expected <= set(build['sha256']) and
            all(re.fullmatch(r'[0-9a-f]{64}', v) is not None for v in build['sha256'].values()) and
            build['versions'] and build['gomaxprocs'] and (fixture or build['images']), 'incomplete build evidence')
    verified = []
    location = root / ('binary' if fixture else 'fixture/bin')
    for name, digest in sorted(build['sha256'].items()):
        with (location / name).open('rb') as file:
            require(hashlib.file_digest(file, 'sha256').hexdigest() == digest, f'{name} binary SHA-256 mismatch')
        verified.append(name)
    return verified


def compare(trials, fixture):
    data = list(trials.values())
    baseline = data[0]
    for case in data[1:]:
        require(case['workload'] == baseline['workload'], 'fixed-offer configuration/rounds/operations differ across arms')
        require(case['runtime'] == baseline['runtime'] and case['sample_interval_ms'] == baseline['sample_interval_ms'] and
                case['storage']['host'] == baseline['storage']['host'] and
                case['storage']['process_limits'] == baseline['storage']['process_limits'], 'runtime or sampler differs across arms')
        if not fixture:
            require(all(case['mounts'][key] == baseline['mounts'][key]
                        for key in ('backend_fs', 'backend_mount', 'wal_mount', 'kernel', 'machine', 'python_version', 'gomaxprocs')) and
                    case['command'] == baseline['command'], 'non-treatment mount, kernel or command differs across arms')
    if not fixture and 'A1' in trials and 'A2' in trials:
        require(trials['A1']['mounts']['wal_fs'] == trials['A2']['mounts']['wal_fs'], 'baseline WAL filesystem changes between pairs')
    require(len({case['membership']['cluster_id'] for case in data}) == len(data) and
            all(a['window_unix_ns'][1] <= b['window_unix_ns'][0] for a, b in zip(data, data[1:])),
            'trials reused a cluster or did not run sequentially in ABBA order')
    etcd_builds = {(m['etcd_version'], m['etcd_git_sha']) for case in data for m in case['membership']['members'].values()}
    require(len(etcd_builds) == 1, 'etcd voters used different builds')
    pairs = {}
    for pair, a, b in [('A1/B1', 'A1', 'B1'), ('A2/B2', 'A2', 'B2')]:
        if a in trials and b in trials:
            before, after = trials[a], trials[b]
            pairs[pair] = {'tmpfs_minus_volume_slowest_hz': after['slowest_hz'] - before['slowest_hz'],
                           'tmpfs_minus_volume_motion_rows': after['motion_rows_acknowledged'] - before['motion_rows_acknowledged'],
                           'tmpfs_minus_volume_input_p99_ns': after['input_p99_ns'] - before['input_p99_ns']}
    return pairs


def brief(arm, case):
    store = case['storage']
    print(f"{arm} {case['slowest_worker']} {case['slowest_hz']:.3f} Hz; inputs={case['workload']['operations']['input']['attempts']}; "
          f"motion_rows={case['motion_rows_acknowledged']}; gate_exit={case['gate']['exit']}; leader={store['leader']}")
    for name, voter in store['voters'].items():
        values = []
        for what, metric in voter['histograms'].items():
            mean = metric['mean_seconds']
            p99 = metric['p99_bucket_seconds']
            if p99:
                values.append(f'{what}: n={metric["count"]} mean={mean * 1000:.3f} ms p99=({p99[0]}, {p99[1]}] s')
            else:
                values.append(f'{what}: n=0')
        for what, metric in store.get('compaction', {}).get('voters', {}).get(name, {}).get(
                'full_window', {}).get('histograms', {}).items():
            if metric['status'] != 'measured':
                values.append(f'compaction_{what}: {metric["status"]}')
            elif bound := metric['p99_bucket_milliseconds']:
                values.append(f'compaction_{what}: n={metric["count"]} mean={metric["mean_milliseconds"]:.3f} ms '
                              f'p99=({bound[0]}, {bound[1]}] ms')
            else:
                values.append(f'compaction_{what}: n=0')
        print(f'  {name} {voter["role"]} ' + '; '.join(values))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('arms', nargs='*', default=ARMS)
    parser.add_argument('--workers', type=int, choices=(4, 8), default=8)
    parser.add_argument('--fixture', action='store_true', help='replay archived data without WAL treatment metadata')
    parser.add_argument('--mode', choices=('durable-cross-10k',),
                        help='verify the exact 10k MMO fixed offer and authority placement')
    parser.add_argument('--btrfs-nocow', action='store_true',
                        help='require NOCOW inheritance evidence for the single A1 Btrfs trial')
    parser.add_argument('--mmo-setup-budget-seconds', type=int,
                        help='verify a Bot allowance for setup and drain from 120 to 600 seconds (default 120)')
    parser.add_argument('--mmo-duration-seconds', type=int,
                        help='verify the explicitly selected 10k MMO duration, 120–1800 in steps of 5 (default 120)')
    parser.add_argument('--durable-sticky-ownership', action='store_true',
                        help='require fixed authority placement in the 10k MMO command and report')
    parser.add_argument('--sticky-motion-marker-delta', action='store_true',
                        help='verify the optional fixed-ownership marker delta in the 10k MMO fixture')
    parser.add_argument('--sticky-motion-compact-read-fusion', action='store_true',
                        help='require the fused compact read treatment')
    parser.add_argument('--sticky-motion-prelock-read', action='store_true',
                        help='require compact prelock sampling treatment')
    parser.add_argument('--sticky-motion-page-guards', action='store_true',
                        help='require successful compact motion page guard batches')
    parser.add_argument('--sticky-motion-page-wire-v2', action='store_true',
                        help='verify the compact v2 wire format in the guarded motion page configuration')
    parser.add_argument('--sticky-motion-guard-reuse', action='store_true',
                        help='require complete motion samples proved by current cohort guards')
    parser.add_argument('--sticky-motion-guard-reuse-rebase', action='store_true',
                        help='require successfully rebased compact rows from acknowledged in-Tick velocity writes')
    parser.add_argument('--sticky-motion-tick-velocity', action='store_true',
                        help='require guarded velocity commands committed with their Tick')
    add_tick_velocity_wait_argument(parser)
    parser.add_argument('--sticky-motion-guarded-route-hint', action='store_true',
                        help='verify guarded velocity route hints in the Bot configuration')
    parser.add_argument('--sticky-motion-base-hints', action='store_true',
                        help='verify the option to prove unchanged compact physical bases')
    parser.add_argument('--sticky-motion-marker-prefetch', action='store_true',
                        help='verify bounded canonical row prefetch for sticky marker delta')
    parser.add_argument('--compare-motion-pages', action='store_true',
                        help='verify the fixed 10k MMO configuration for the motion page trial')
    parser.add_argument('--sticky-motion-pages', action='store_true',
                        help='require compact motion pages in the comparison treatment')
    etcd_compaction.add_arguments(parser)
    linux_io.add_argument(parser)
    args = parser.parse_args()
    cross_10k = args.mode == 'durable-cross-10k'
    try:
        validate_btrfs_nocow(args.btrfs_nocow, None if args.fixture else args.mode, args.arms)
        mmo_duration_seconds(args.mode, args.mmo_duration_seconds)
        mmo_setup_budget_seconds(args.mode, args.mmo_setup_budget_seconds)
        mmo_compaction_tuning(args.mode, args.etcd_compaction_batch_limit, args.etcd_compaction_sleep_ms)
        validate_linux_io_mode(args.linux_io_sample_ms, args.mode)
        validate_mmo_motion_pages(args.mode, sticky=args.durable_sticky_ownership, compare=args.compare_motion_pages,
                                  pages=args.sticky_motion_pages, marker_delta=args.sticky_motion_marker_delta,
                                  marker_prefetch=args.sticky_motion_marker_prefetch, base_hints=args.sticky_motion_base_hints,
                                  compact_fusion=args.sticky_motion_compact_read_fusion, prelock_read=args.sticky_motion_prelock_read,
                                  page_guards=args.sticky_motion_page_guards, guard_reuse=args.sticky_motion_guard_reuse,
                                  tick_velocity=args.sticky_motion_tick_velocity,
                                  guarded_route_hint=args.sticky_motion_guarded_route_hint,
                                  tick_velocity_max_wait_ms=args.sticky_motion_tick_velocity_max_wait_ms,
                                  guard_reuse_rebase=args.sticky_motion_guard_reuse_rebase,
                                  page_wire_v2=args.sticky_motion_page_wire_v2)
    except ValueError as err:
        parser.error(str(err))
    if args.durable_sticky_ownership and not cross_10k:
        parser.error('--durable-sticky-ownership requires --mode durable-cross-10k')
    if args.sticky_motion_marker_delta and (not cross_10k or not args.durable_sticky_ownership):
        parser.error('--sticky-motion-marker-delta requires --mode durable-cross-10k and --durable-sticky-ownership')
    if args.sticky_motion_marker_prefetch and not args.sticky_motion_marker_delta:
        parser.error('--sticky-motion-marker-prefetch requires --sticky-motion-marker-delta')
    if cross_10k and (args.fixture or args.workers != 8):
        parser.error('--mode durable-cross-10k requires a native WAL fixture with eight Workers')
    if any(arm not in ARMS for arm in args.arms) or sorted(set(args.arms), key=ARMS.index) != list(args.arms):
        parser.error('arms must be unique and in A1 B1 B2 A2 order')
    with localcontext() as exact:
        exact.prec = 50
        build = read(args.root / 'build.json')
        binaries = verify_build(args.root, build, args.fixture)
        trials = {}
        for arm in args.arms:
            try:
                trials[arm] = read_trial(args.root, arm, build, args.fixture, args.workers,
                                         cross_10k=cross_10k, durable_sticky_ownership=args.durable_sticky_ownership,
                                         sticky_motion_marker_delta=args.sticky_motion_marker_delta,
                                         sticky_motion_marker_prefetch=args.sticky_motion_marker_prefetch,
                                         sticky_motion_base_hints=args.sticky_motion_base_hints,
                                         sticky_motion_compact_read_fusion=args.sticky_motion_compact_read_fusion,
                                         sticky_motion_prelock_read=args.sticky_motion_prelock_read,
                                         sticky_motion_page_guards=args.sticky_motion_page_guards,
                                         sticky_motion_page_wire_v2=args.sticky_motion_page_wire_v2,
                                         sticky_motion_guard_reuse=args.sticky_motion_guard_reuse,
                                         sticky_motion_guard_reuse_rebase=args.sticky_motion_guard_reuse_rebase,
                                         sticky_motion_tick_velocity=args.sticky_motion_tick_velocity,
                                         sticky_motion_guarded_route_hint=args.sticky_motion_guarded_route_hint,
                                         sticky_motion_tick_velocity_max_wait_ms=args.sticky_motion_tick_velocity_max_wait_ms,
                                         linux_io_sample_ms=args.linux_io_sample_ms,
                                         mmo_duration=args.mmo_duration_seconds, mmo_setup_budget=args.mmo_setup_budget_seconds,
                                         compare_motion_pages=args.compare_motion_pages,
                                         sticky_motion_pages=args.sticky_motion_pages,
                                         compaction_batch_limit=args.etcd_compaction_batch_limit,
                                         compaction_sleep_ms=args.etcd_compaction_sleep_ms, btrfs_nocow=args.btrfs_nocow)
            except (ValueError, KeyError, OSError, ArithmeticError, TypeError) as err:
                raise ValueError(f'{arm}: {err}') from err
            brief(arm, trials[arm])
        pairs = compare(trials, args.fixture)
        if args.fixture:
            pairs = {key: {field.replace('tmpfs_minus_volume', 'B_minus_A'): val for field, val in value.items()}
                     for key, value in pairs.items()}
        result = {'build': build, 'verified_binary_sha256': binaries, 'fixture': args.fixture, 'trials': trials, 'pairs': pairs}
        if args.mmo_duration_seconds is not None:
            result['mmo_duration_seconds'] = args.mmo_duration_seconds
        if args.mmo_setup_budget_seconds is not None:
            result['mmo_setup_budget_seconds'] = args.mmo_setup_budget_seconds
        with args.output.open('w') as sink:
            json.dump(result, sink, separators=(',', ':'), default=str)
            sink.write('\n')
    return int(cross_10k and any(case['gate']['exit'] for case in trials.values()))


if __name__ == '__main__':
    raise SystemExit(main())
