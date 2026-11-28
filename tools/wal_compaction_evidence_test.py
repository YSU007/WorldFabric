from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest

import capacity_resources as resources
import verify_wal_media as verify


STEMS = {
    'db_pause': 'etcd_debugging_mvcc_db_compaction_pause_duration_milliseconds',
    'index_pause': 'etcd_debugging_mvcc_index_compaction_pause_duration_milliseconds',
    'db_total': 'etcd_debugging_mvcc_db_compaction_total_duration_milliseconds',
}


def histogram(stem, step):
    return {
        f'{stem}_bucket{{le="5"}}': str(100 + 3 * step),
        f'{stem}_bucket{{le="10"}}': str(120 + 5 * step),
        f'{stem}_bucket{{le="+Inf"}}': str(125 + 7 * step),
        f'{stem}_count': str(125 + 7 * step),
        f'{stem}_sum': str(1200 + 56 * step),
    }


class CompactionEvidenceTests(unittest.TestCase):
    def test_capture_preserves_the_raw_prometheus_compaction_series(self):
        expected = {key: value for stem in STEMS.values() for key, value in histogram(stem, 1).items()}
        payload = ''.join(f'{key} {value}\n' for key, value in expected.items())
        body = (payload + 'etcd_debugging_mvcc_db_compaction_last 120\n').encode()
        self.assertEqual(resources.selected_etcd_metrics(body), expected)

    def evidence(self, compact=True):
        start = 100 * verify.NS
        end = start + 120 * verify.NS
        offsets = ((1, 2), (30, 31), (58, 59), (59, 61), (61, 62), (90, 91), (118, 119))
        samples = []
        for i, voter in enumerate(sorted(verify.VOTERS)):
            for j, (left, right) in enumerate(offsets):
                series = dict(zip(verify.ROLE_SERIES, ('1', str(int(i == 0)), '1', '3'), strict=True))
                for stem in verify.HISTOGRAMS.values():
                    series.update(histogram(stem, j))
                if compact:
                    for stem in STEMS.values():
                        series.update(histogram(stem, j))
                samples.append(dict(kind='etcd', name=voter, series=series, started_unix_ns=start + left * verify.NS,
                                    ended_unix_ns=start + right * verify.NS, started_monotonic_ns=left * verify.NS,
                                    ended_monotonic_ns=right * verify.NS))
        manifest = dict(status='captured', memory_budget_exhausted=False, workload_started_unix_ns=start,
                        workload_ended_unix_ns=end, marker_unix_ns=start, process_limits={}, host={},
                        coverage={'etcd': {voter: len(offsets) for voter in verify.VOTERS}})
        return start, end, manifest, samples

    def read_evidence(self, start, end, manifest, samples):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / 'resource-observation.json').write_text(json.dumps(manifest))
            (root / 'resource-samples.jsonl').write_text(''.join(json.dumps(sample) + '\n' for sample in samples))
            return verify.storage_samples(root, start, end)

    def test_full_window_and_slices_report_different_counter_cursors(self):
        start, end, manifest, samples = self.evidence()
        result = self.read_evidence(start, end, manifest, samples)
        compaction = result['compaction']
        self.assertEqual(compaction['unit'], 'milliseconds')
        self.assertEqual(compaction['slice_ns'], 60 * verify.NS)
        self.assertEqual(set(compaction['voters']), verify.VOTERS)
        for voter in compaction['voters'].values():
            window = voter['full_window']
            self.assertEqual(window['window_unix_ns'], [start, end])
            self.assertEqual(window['samples'], 7)
            self.assertEqual(window['covered_ns'], 117 * verify.NS)
            self.assertEqual(window['coverage'], Decimal('0.975'))
            self.assertEqual(window['scrape_cursors'][0]['started_unix_ns'], start + verify.NS)
            self.assertEqual(window['scrape_cursors'][-1]['ended_monotonic_ns'], 119 * verify.NS)
            for metric in window['histograms'].values():
                self.assertEqual(metric['status'], 'measured')
                self.assertEqual(metric['count'], 42)
                self.assertEqual(metric['sum_milliseconds'], Decimal(336))
                self.assertEqual(metric['mean_milliseconds'], Decimal(8))
                self.assertEqual(metric['p50_bucket_milliseconds'], [Decimal(5), Decimal(10)])
                self.assertEqual(metric['p99_bucket_milliseconds'], [Decimal(10), '+Inf'])
                self.assertEqual(metric['p99_9_bucket_milliseconds'], [Decimal(10), '+Inf'])
                self.assertEqual(metric['bucket_deltas'], [['5', 18], ['10', 30], ['+Inf', 42]])
            first, second = voter['slices']
            self.assertEqual(first['window_unix_ns'], [start, start + 60 * verify.NS])
            self.assertEqual(second['window_unix_ns'], [start + 60 * verify.NS, end])
            self.assertEqual((first['samples'], second['samples']), (3, 3))
            self.assertEqual(first['scrape_cursors'][-1]['ended_unix_ns'], start + 59 * verify.NS)
            self.assertEqual(second['scrape_cursors'][0]['started_unix_ns'], start + 61 * verify.NS)
            self.assertEqual([item['histograms']['db_pause']['count'] for item in voter['slices']], [14, 14])
        self.assertEqual(result['voters']['capacity-0']['histograms']['wal_fsync']['count'], 42)
        self.assertIn('p99_bucket_seconds', result['voters']['capacity-0']['histograms']['wal_fsync'])

    def test_absent_or_bad_optional_series_does_not_fail_legacy_verification(self):
        old = self.read_evidence(*self.evidence(compact=False))
        self.assertNotIn('compaction', old)
        start, end, manifest, samples = self.evidence()
        first = samples[0]['series']
        for key in tuple(first):
            if key.startswith(STEMS['db_pause']):
                del first[key]
        samples[2]['series'][STEMS['db_total'] + '_count'] = '0'
        for row in samples[:7]:
            row['series'].update(histogram(STEMS['index_pause'], 0))
        current = self.read_evidence(start, end, manifest, samples)
        self.assertEqual(current['voters'], old['voters'])
        metrics = current['compaction']['voters']['capacity-0']['full_window']['histograms']
        self.assertEqual(metrics['db_pause'], {'status': 'incomplete', 'samples_with_histogram': 6})
        self.assertEqual(metrics['db_total']['status'], 'invalid')
        self.assertEqual(metrics['index_pause']['status'], 'measured')
        self.assertEqual(metrics['index_pause']['count'], 0)
        self.assertIsNone(metrics['index_pause']['p99_bucket_milliseconds'])
        self.assertEqual(verify.compaction_window(samples[:1], start, end)['histograms']['index_pause'],
                         {'status': 'insufficient_coverage'})

    def test_long_import_keeps_a_full_window_without_unbounded_slices(self):
        start, end, _, samples = self.evidence()
        out = verify.compaction_evidence({'capacity-0': samples[:7]}, start, end + 3600 * verify.NS)
        self.assertEqual(out['slice_status'], 'window_exceeds_slice_limit')
        self.assertFalse(out['voters']['capacity-0']['slices'])
        self.assertEqual(out['voters']['capacity-0']['full_window']['histograms']['db_total']['count'], 42)
