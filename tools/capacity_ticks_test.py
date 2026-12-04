from io import StringIO
import json
from threading import Event
import unittest

from worker_cadence import (
    _sample, _worker_metrics, check_worker_tick_gate, summarize_worker_tick_segments, summarize_worker_ticks, tick_counters,
)


SECOND = 1_000_000_000
START = 1_767_225_600 * SECOND
WINDOW = {
    "workload_started_unix_ns": START,
    "workload_ended_unix_ns": START + 10 * SECOND,
    "workload": {"elapsed_ns": 10 * SECOND},
}


def sample(at, attempts, failures, worker="node-0", **values):
    row = {
        "worker": worker,
        "started_unix_ns": START + at - 1_000,
        "ended_unix_ns": START + at + 1_000,
        "started_monotonic_ns": 20 * SECOND + at - 1_000,
        "ended_monotonic_ns": 20 * SECOND + at + 1_000,
        "attempts": attempts,
        "failures": failures,
    }
    row.update(values)
    return row


def waits(**paths):
    return {path: {"count": count, "sum_seconds": seconds} for path, (count, seconds) in paths.items()}


class WorkerTickEvidenceTests(unittest.TestCase):
    def test_segmented_cadence_reveals_a_slow_workload_period(self):
        rows = [
            sample(SECOND // 4, 5, 0),
            sample(19 * SECOND // 4, 95, 0),
            sample(21 * SECOND // 4, 125, 0),
            sample(39 * SECOND // 4, 191, 0),
        ]
        self.assertEqual(check_worker_tick_gate(summarize_worker_ticks(rows, WINDOW, ["node-0"]), 18)["failures"], [])
        first, second = summarize_worker_tick_segments(iter(rows), WINDOW, ["node-0"], 5 * SECOND)
        self.assertEqual(first["workload_ended_unix_ns"], second["workload_started_unix_ns"])
        self.assertEqual(second["workload_ended_unix_ns"], WINDOW["workload_ended_unix_ns"])
        self.assertEqual(first["workers"]["node-0"]["success_hz"], 20)
        self.assertEqual(second["workers"]["node-0"]["successes"], 66)
        self.assertEqual(check_worker_tick_gate(first, 18)["failures"], [])
        self.assertEqual(check_worker_tick_gate(second, 18)["failures"],
                         ["node-0: 14.667 successful Tick Hz below 18"])

    def test_segmented_cadence_requires_complete_intervals_and_samples(self):
        rows = [sample(SECOND, 20, 0), sample(5 * SECOND, 100, 0), sample(9 * SECOND, 180, 0)]
        first, second = summarize_worker_tick_segments(rows, WINDOW, ["node-0"], 5 * SECOND)
        for segment in (first, second):
            row = segment["workers"]["node-0"]
            self.assertEqual((row["samples"], row["issue"]), (1, "insufficient_samples"))
        for length in (0, 4 * SECOND, 15 * SECOND):
            with self.subTest(length=length), self.assertRaisesRegex(ValueError, "must divide"):
                summarize_worker_tick_segments(rows, WINDOW, ["node-0"], length)
        with self.assertRaisesRegex(ValueError, "elapsed time must agree"):
            summarize_worker_tick_segments(rows, {**WINDOW, "workload": {"elapsed_ns": 5 * SECOND}},
                                           ["node-0"], 5 * SECOND)

    def test_configured_event_poll_reports_a_missing_series(self):
        report = {
            "workload_started_unix_ns": START,
            "workload_ended_unix_ns": START + 10 * SECOND,
            "workload": {"elapsed_ns": 10 * SECOND},
            "hybrid_event_interval_ns": 25_000_000,
            "hybrid_coalesce_due": True,
        }
        rows = (sample(SECOND, 2, 0), sample(9 * SECOND, 162, 0))
        summary = summarize_worker_ticks(rows, report, ["node-0"])
        self.assertTrue(summary["hybrid_coalesce_due"])
        result = summary["workers"]["node-0"]
        self.assertEqual(result["success_hz"], 20)
        self.assertEqual(result["event_polls"], {"status": "unavailable", "issue": "missing_or_invalid_samples"})
        self.assertEqual(check_worker_tick_gate(summary, 18)["failures"], [])
        default = summarize_worker_ticks(rows, WINDOW, ["node-0"])
        self.assertNotIn("event_polls", default["workers"]["node-0"])

    def test_coalesced_hybrid_counter_is_optional_and_preserves_precision(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        name = b"dwe_world_hybrid_coalesced_passes_total "
        self.assertNotIn("hybrid_cadence", _worker_metrics(tick))
        self.assertEqual(_worker_metrics(tick + name + b"9007199254740993\n")["hybrid_cadence"],
                         {"coalesced_passes": 9007199254740993})
        self.assertEqual(_worker_metrics(tick + name + b"0\n" + name + b"0\n")["hybrid_cadence"],
                         {"coalesced_passes": None})

    def test_stamped_scope_counters_keep_older_worker_samples(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 0\n"
        prior = tick + (
            b'dwe_world_work_tick_stamped_scope_total{kind="reconciled"} 12\n'
            b'dwe_world_work_tick_stamped_scope_total{kind="exception_rows"} 2\n'
        )
        self.assertEqual(_worker_metrics(prior)["work_tick_stamped_scope"], {"reconciled": 12, "exception_rows": 2})
        evidence = prior + (
            b'dwe_world_work_tick_stamped_scope_total{kind="direct_successors"} 3\n'
            b'dwe_world_work_tick_stamped_scope_total{kind="acknowledged_rows"} 9007199254740993\n'
        )
        self.assertEqual(_worker_metrics(evidence)["work_tick_stamped_scope"], {
            "reconciled": 12, "exception_rows": 2, "direct_successors": 3, "acknowledged_rows": 9_007_199_254_740_993,
        })

    def test_lossless_motion_encoder_counters_are_optional(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 0\n"
        self.assertNotIn("motion_lossless", _worker_metrics(tick))
        evidence = tick + (
            b'dwe_world_motion_lossless_encode_total{format="v3"} 19\n'
            b'dwe_world_motion_lossless_encode_total{format="v2_fallback"} 7\n'
            b'dwe_world_motion_lossless_encoded_bytes_total 45312\n'
            b'dwe_world_motion_lossless_saved_bytes_total 9007199254740993\n'
        )
        self.assertEqual(_worker_metrics(evidence)["motion_lossless"], {
            "v3": 19, "v2_fallback": 7, "encoded_bytes": 45_312, "saved_bytes": 9_007_199_254_740_993,
        })

    def test_replica_selection_counters_distinguish_paths_and_preserve_precision(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 0\n"
        self.assertNotIn("replica_selections", _worker_metrics(tick))
        reset = b'dwe_mesh_replica_selections_total{path="reset",mode="scan"} 9007199254740993\n'
        evidence = tick + reset + (
            b'dwe_mesh_replica_selections_total{path="reset",mode="index"} 0\n'
            b'dwe_mesh_replica_selections_total{mode="scan",path="local"} 7\n'
            b'dwe_mesh_replica_selections_total{path="local",mode="index"} 83\n'
        )
        self.assertEqual(_worker_metrics(evidence)["replica_selections"], {
            "reset_scan": 9_007_199_254_740_993, "reset_index": 0, "local_scan": 7, "local_index": 83,
        })
        duplicate = b'dwe_mesh_replica_selections_total{mode="scan",path="reset"} 1\n'
        self.assertIsNone(_worker_metrics(evidence + duplicate)["replica_selections"]["reset_scan"])
        self.assertIsNone(_worker_metrics(tick + reset.replace(b"9007199254740993", b"-1"))
                          ["replica_selections"]["reset_scan"])

    def test_runtime_network_uses_actual_window_and_invalidates_reset(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 0\n"
        source = b"dwe_service_socket_received_bytes_total 9007199254740993\n"
        metric = "accepted_socket_received_bytes"
        self.assertEqual(_worker_metrics(tick + source)["runtime_network"], {metric: 9_007_199_254_740_993})
        rows = [
            sample(SECOND, 20, 0, runtime_network={metric: 9_007_199_254_740_993}),
            sample(9 * SECOND, 180, 0, runtime_network={metric: 9_007_199_254_741_793}),
        ]
        def summary():
            return summarize_worker_ticks(rows, WINDOW, ["node-0"])["workers"]["node-0"]["runtime_network"][metric]
        self.assertEqual(summary(), {"status": "measured", "delta": 800, "bytes_per_second": 100})
        rows[1]["runtime_network"][metric] = 1
        self.assertEqual(summary(), {"status": "unavailable", "issue": "counter_reset"})

    def test_go_runtime_parser_keeps_units_counts_and_optional_fields(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 0\n"
        self.assertNotIn("go_runtime", _worker_metrics(tick))
        reduced = b"dwe_go_gc_cycles_total 5447\ndwe_go_heap_allocated_bytes_total 9007199254740993\n"
        self.assertEqual(_worker_metrics(tick + reduced)["go_runtime"], {
            "gc_cycles": 5_447, "heap_allocated_bytes": 9_007_199_254_740_993,
        })
        evidence = tick + reduced + (
            b"dwe_go_gc_pause_seconds_total 0.0125\n"
            b"dwe_go_cpu_gc_seconds_total 8.125\n"
            b"dwe_go_cpu_gc_pause_seconds_total 0.05\n"
            b"dwe_go_cpu_gc_mark_idle_seconds_total 3.125\n"
            b"dwe_go_cpu_available_seconds_total 123.75\n"
            b"dwe_go_cpu_user_seconds_total 45.5\n"
        )
        self.assertEqual(_worker_metrics(evidence)["go_runtime"], {
            "gc_cycles": 5_447, "heap_allocated_bytes": 9_007_199_254_740_993,
            "gc_pause_wall_seconds": .0125, "gc_cpu_seconds": 8.125, "gc_pause_cpu_seconds": .05,
            "gc_idle_mark_cpu_seconds": 3.125, "available_cpu_seconds": 123.75, "user_cpu_seconds": 45.5,
        })
        for invalid in (b"NaN", b"+Inf", b"-1.25", b""):
            with self.subTest(invalid=invalid):
                value = _worker_metrics(tick + b"dwe_go_cpu_gc_seconds_total " + invalid + b"\n")
                self.assertIsNone(value["go_runtime"]["gc_cpu_seconds"])
        duplicate = evidence + b"dwe_go_cpu_gc_seconds_total 7\n"
        self.assertIsNone(_worker_metrics(duplicate)["go_runtime"]["gc_cpu_seconds"])

    def test_go_runtime_window_counts_only_full_workload_samples(self):
        baseline = 9_007_199_254_740_993
        rows = [
            sample(0, 0, 0, go_runtime={"gc_cpu_seconds": .125}),
            sample(SECOND, 100, 0, go_runtime={
                "gc_cpu_seconds": 4.125, "gc_cycles": 9, "heap_allocated_bytes": baseline,
            }),
            sample(9 * SECOND, 260, 0, go_runtime={
                "gc_cpu_seconds": 5.375, "gc_cycles": 12, "heap_allocated_bytes": baseline + 1,
            }),
            sample(10 * SECOND, 300, 0, go_runtime={"gc_cpu_seconds": 55.0}),
            sample(SECOND, 100, 0, worker="old"),
            sample(9 * SECOND, 260, 0, worker="old"),
        ]
        result = summarize_worker_ticks(rows, WINDOW, ("node-0", "old"))
        self.assertEqual(result["workers"]["node-0"]["go_runtime"], {
            "gc_cpu_seconds": {"status": "measured", "delta": 1.25},
            "gc_cycles": {"status": "measured", "delta": 3},
            "heap_allocated_bytes": {"status": "measured", "delta": 1},
        })
        self.assertNotIn("go_runtime", result["workers"]["old"])
        self.assertEqual(check_worker_tick_gate(result, 18)["failures"], [])

    def test_go_runtime_tracks_each_counter_independently_of_tick_gate(self):
        for middle, expected in (
            ({"go_runtime": {"gc_cpu_seconds": .5, "gc_cycles": 10}}, "counter_reset"),
            ({"go_runtime": {"gc_cpu_seconds": True, "gc_cycles": 10}}, "missing_or_invalid_samples"),
            ({"go_runtime": {"gc_cycles": 10}}, "missing_or_invalid_samples"),
            ({"error": "scrape failed"}, "missing_or_invalid_samples"),
        ):
            with self.subTest(middle=middle):
                rows = [
                    sample(SECOND, 100, 0, go_runtime={"gc_cpu_seconds": 4.125, "gc_cycles": 9}),
                    sample(5 * SECOND, 180, 0, **middle),
                    sample(9 * SECOND, 260, 0, go_runtime={"gc_cpu_seconds": 5.375, "gc_cycles": 12}),
                ]
                result = summarize_worker_ticks(rows, WINDOW, ("node-0",))
                worker = result["workers"]["node-0"]
                self.assertEqual(worker["go_runtime"]["gc_cpu_seconds"], {"status": "unavailable", "issue": expected})
                if "error" not in middle:
                    self.assertEqual(worker["go_runtime"]["gc_cycles"], {"status": "measured", "delta": 3})
                    self.assertEqual(check_worker_tick_gate(result, 18)["failures"], [])
                self.assertEqual(worker["success_hz"], 20)

    def test_counter_parser_rejects_missing_repeated_and_invalid_values(self):
        valid = b"""# TYPE dwe_world_ticks_total counter
dwe_world_ticks_total 9007199254740993
dwe_world_tick_failures_total 3
dwe_world_tick_failures_total_labeled{cause="unknown"} 5
"""
        self.assertEqual(tick_counters(valid), (9007199254740993, 3))
        cases = (
            b"",
            valid + b"dwe_world_ticks_total 3\n",
            valid.replace(b"9007199254740993", b"2"),
            valid.replace(b"9007199254740993", b"1.9"),
            valid.replace(b"9007199254740993", b"-1"),
        )
        for invalid in cases:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                tick_counters(invalid)

    def test_worker_tick_catchup_counters_are_not_attempts_or_successes(self):
        base = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        evidence = base + (
            b"dwe_world_tick_catchup_max_retained 2\n"
            b'dwe_world_tick_catchup_deadlines_total{outcome="retained"} 3\n'
            b'dwe_world_tick_catchup_deadlines_total{outcome="skipped"} 9007199254740993\n'
        )
        self.assertEqual(_worker_metrics(evidence), {
            "attempts": 20, "failures": 1,
            "worker_tick_catchup": {"max_retained": 2, "retained": 3, "skipped": 9_007_199_254_740_993},
        })
        self.assertEqual(tick_counters(evidence), tick_counters(base))

    def test_scalar_handoff_metrics_preserve_count_and_seconds(self):
        body = (
            b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
            b"dwe_world_handoffs_total 9007199254740993\ndwe_world_handoff_failures_total 3\n"
        )
        name = b"dwe_world_handoff_seconds_total "
        self.assertEqual(_worker_metrics(body + name + b"7.125e-3\n")["scalar_handoffs"],
                         {"attempts": 9007199254740993, "failures": 3, "sum_seconds": 0.007125})
        for invalid in (name + b"NaN\n", name + b"-1\n", name + b"1\n" + name + b"1\n"):
            self.assertIsNone(_worker_metrics(body + invalid)["scalar_handoffs"]["sum_seconds"])

    def test_timer_target_finalize_counter_is_optional_and_exact(self):
        body = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        name = b'dwe_world_timer_target_finalize_total{kind="target_applied"} '
        self.assertNotIn("timer_target_finalize", _worker_metrics(body))
        self.assertEqual(_worker_metrics(body + name + b"9007199254740993\n")["timer_target_finalize"],
                         {"target_applied": 9007199254740993})
        self.assertEqual(_worker_metrics(body + (name + b"2\n") * 2)["timer_target_finalize"],
                         {"target_applied": None})

    def test_worker_tick_catchup_parses_counters_and_bound(self):
        body = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        retained = b'dwe_world_tick_catchup_deadlines_total{outcome="retained"} 9007199254740993\n'
        skipped = b'dwe_world_tick_catchup_deadlines_total{outcome="skipped"} 4\n'
        bound = b"dwe_world_tick_catchup_max_retained 2\n"
        self.assertNotIn("worker_tick_catchup", _worker_metrics(body))
        self.assertEqual(_worker_metrics(body + retained + skipped + bound)["worker_tick_catchup"],
                         {"max_retained": 2, "retained": 9007199254740993, "skipped": 4})

    def test_motion_lock_parser_is_optional_and_requires_both_counters(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertEqual(_worker_metrics(tick), {"attempts": 20, "failures": 1})
        count = b'dwe_world_motion_lock_wait_seconds_count{path="tick"} '
        total = b'dwe_world_motion_lock_wait_seconds_sum{path="tick"} '
        command = (
            b'dwe_world_motion_lock_wait_seconds_sum{path="command"} 25e-3\n'
            b'dwe_world_motion_lock_wait_seconds_count{path="command"} 10\n'
            b'dwe_world_motion_lock_wait_seconds_bucket{path="command",le="+Inf"} 10\n'
        )
        valid = tick + count + b"9007199254740993\n" + total + b"1.5\n" + command
        self.assertEqual(_worker_metrics(valid)["motion_lock_wait"],
                         waits(tick=(9007199254740993, 1.5), command=(10, .025)))
        cases = (
            count + b"1\n",  # sum missing
            count + b"18446744073709551616\n" + total + b"1\n",
            count + b"-1\n" + total + b"1\n",
            count + b"1\n" + total + b"NaN\n",
            count + b"1\n" + total + b"+Inf\n",
            count + b"1\n" + total + b"-1\n",
            count + b"1\n" + count + b"1\n" + total + b"1\n",
        )
        for invalid in cases:
            with self.subTest(invalid=invalid):
                parsed = _worker_metrics(tick + invalid + command)
                self.assertEqual(parsed["motion_lock_wait"], {"tick": None, **waits(command=(10, .025))})
                self.assertEqual((parsed["attempts"], parsed["failures"]), (20, 1))

    def test_durable_tick_stage_parser_keeps_only_known_complete_pairs(self):
        body = b"""dwe_world_ticks_total 20
dwe_world_tick_failures_total 1
dwe_world_motion_lock_wait_seconds_count{path="tick"} 10
dwe_world_motion_lock_wait_seconds_sum{path="tick"} 0.5
dwe_world_durable_tick_stage_duration_seconds_count{stage="sample"} 21
dwe_world_durable_tick_stage_duration_seconds_sum{stage="sample"} 2.625
dwe_world_durable_tick_stage_duration_seconds_count{stage="motion_batch"} 19
dwe_world_durable_tick_stage_duration_seconds_sum{stage="motion_batch"} 2.375
dwe_world_durable_tick_stage_duration_seconds_count{stage="entity_jobs"} 15
dwe_world_durable_tick_stage_duration_seconds_sum{stage="entity_jobs"} 1.875
dwe_world_durable_tick_stage_duration_seconds_count{stage="publish"} 18
dwe_world_durable_tick_stage_duration_seconds_sum{stage="publish"} 2.25
dwe_world_durable_tick_stage_duration_seconds_count{stage="unknown"} 1
dwe_world_durable_tick_stage_duration_seconds_bucket{stage="sample",le="+Inf"} 21
"""
        parsed = _worker_metrics(body)
        self.assertEqual(parsed["motion_lock_wait"], waits(tick=(10, .5)))
        expected = waits(sample=(21, 2.625), motion_batch=(19, 2.375), entity_jobs=(15, 1.875), publish=(18, 2.25))
        self.assertEqual(parsed["durable_tick_stages"], expected)
        malformed = body.replace(b'{stage="entity_jobs"} 1.875', b'{stage="entity_jobs"} +Inf')
        self.assertEqual(_worker_metrics(malformed)["durable_tick_stages"], {**expected, "entity_jobs": None})
        self.assertEqual(tick_counters(malformed), (20, 1))

    def test_motion_batch_counters_are_optional_and_preserve_integers(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        rows = b"dwe_world_motion_batch_rows_acknowledged_total "
        other = (
            b"dwe_world_motion_batch_acknowledged_total 30\n"
            b"dwe_world_motion_batch_splits_total 2\n"
            b"dwe_world_motion_batch_unknown_total 1\n"
        )
        valid = tick + other + rows + b"9007199254740993\n"
        self.assertEqual(_worker_metrics(valid)["motion_batches"], {
            "acknowledged": 30, "rows_acknowledged": 9007199254740993, "splits": 2, "unknown": 1,
        })
        for malformed in (b"18446744073709551616\n", b"-1\n", b"1.5\n", b"0\n" + rows + b"0\n"):
            with self.subTest(malformed=malformed):
                report = _worker_metrics(tick + other + rows + malformed)
                self.assertIsNone(report["motion_batches"]["rows_acknowledged"])
                self.assertEqual(report["attempts"], 20)

    def test_event_poll_sampling_keeps_exact_optional_counters(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        attempts = b"dwe_world_event_polls_total 9007199254740993\n"
        failures = b"dwe_world_event_poll_failures_total 0\n"
        self.assertNotIn("event_polls", _worker_metrics(tick))
        self.assertEqual(_worker_metrics(tick + failures)["event_polls"], {"failures": 0})
        self.assertEqual(_worker_metrics(tick + attempts + attempts + failures)["event_polls"],
                         {"attempts": None, "failures": 0})
        oversized = b"dwe_world_event_polls_total 18446744073709551616\n"
        self.assertIsNone(_worker_metrics(tick + oversized + failures)["event_polls"]["attempts"])
        self.assertEqual(tick_counters(tick + oversized + failures), (20, 1))

        stop = Event()
        output = StringIO()

        def fetch(_worker):
            stop.set()
            return tick + attempts + failures

        _sample(output, ("node-0",), .1, stop, fetch, str)
        self.assertEqual(json.loads(output.getvalue())["event_polls"],
                         {"attempts": 9007199254740993, "failures": 0})

    def test_revision_hint_counters_are_bounded_and_optional(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("work_tick_revision_hints", _worker_metrics(tick))
        verified = b'dwe_world_work_tick_revision_hint_total{kind="verified_rows"} '
        fallback = b'dwe_world_work_tick_revision_hint_total{kind="fallback_reads"} '
        metrics = _worker_metrics(tick + verified + b"9007199254740993\n" + fallback + b"-1\n")
        self.assertEqual(metrics["work_tick_revision_hints"], {
            "verified_rows": 9007199254740993, "fallback_reads": None,
        })
        self.assertEqual(metrics["attempts"], 20)

    def test_work_tick_items_serialize_exact_optional_counts(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("work_tick_items", _worker_metrics(tick))
        items = (
            b'dwe_world_work_tick_sample_items_total{kind="marker_rows"} 9007199254740993\n'
            b'dwe_world_work_tick_sample_items_total{kind="canonical_requests"} 18446744073709551616\n'
            b'dwe_world_work_tick_sample_items_total{kind="canonical_requested_keys"} 3\n'
            b'dwe_world_work_tick_sample_items_total{kind="canonical_values"} 2\n'
            b'dwe_world_work_tick_sample_items_total{kind="timer_rows_cached"} 5\n'
            b'dwe_world_work_tick_sample_items_total{kind="timer_rows_reused"} 9007199254740993\n'
            b'dwe_world_work_tick_sample_items_total{kind="canonical_settled_stationary_rows"} 9007199254740995\n'
            b'dwe_world_work_tick_sample_items_total{kind="settled_rows_cached"} 8\n'
            b'dwe_world_work_tick_sample_items_total{kind="settled_rows_reused"} 9007199254740997\n'
        )
        stop = Event()
        output = StringIO()

        def fetch(_worker):
            stop.set()
            return tick + items

        _sample(output, ("node-0",), .1, stop, fetch, str)
        self.assertEqual(json.loads(output.getvalue())["work_tick_items"], {
            "marker_rows": 9007199254740993, "canonical_requests": None,
            "canonical_requested_keys": 3, "canonical_values": 2,
            "timer_rows_cached": 5, "timer_rows_reused": 9007199254740993,
            "canonical_settled_stationary_rows": 9007199254740995,
            "settled_rows_cached": 8, "settled_rows_reused": 9007199254740997,
        })

    def test_event_work_marker_transport_counters(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("work_tick_marker_delta", _worker_metrics(tick))
        counters = {
            "attempted_reads": 20, "proved_reads": 18, "fallback_reads": 2,
            "changed_rows": 9007199254740993, "full_rows": 4098,
            "departure_checks": 23, "departures_proved_absent": 19,
        }
        body = tick + "".join(f'dwe_world_work_tick_marker_delta_total{{kind="{name}"}} {value}\n'
                              for name, value in counters.items()).encode()
        self.assertEqual(_worker_metrics(body)["work_tick_marker_delta"], counters)

    def test_event_marker_watch_counters_are_optional(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("work_tick_marker_watch", _worker_metrics(tick))
        counters = {"attempted_reads": 20, "proved_reads": 18, "fallback_reads": 2,
                    "events": 9007199254740993, "deletes": 7}
        body = tick + "".join(f'dwe_world_work_tick_marker_watch_total{{kind="{name}"}} {value}\n'
                              for name, value in counters.items()).encode()
        self.assertEqual(_worker_metrics(body)["work_tick_marker_watch"], counters)

    def test_cold_velocity_counters_preserve_integer_data(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("motion_cold_velocity", _worker_metrics(tick))
        body = tick + (b"dwe_world_motion_cold_velocity_attempts_total 18\n"
                       b"dwe_world_motion_cold_velocity_inputs_total 9007199254740993\n")
        self.assertEqual(_worker_metrics(body)["motion_cold_velocity"],
                         {"attempts": 18, "inputs": 9007199254740993})

    def test_roster_stamp_counters_retain_exact_integers(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("work_tick_roster_stamp", _worker_metrics(tick))
        counts = {"attempt": 9007199254740993, "proof": 9007199254740992, "miss": 1}
        body = tick + "".join(f'dwe_world_work_tick_roster_stamp_total{{outcome="{name}"}} {count}\n'
                              for name, count in counts.items()).encode()
        self.assertEqual(_worker_metrics(body)["work_tick_roster_stamp"], counts)

    def test_cold_roster_shard_counters_and_cache_gauges(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("work_tick_roster_cold_shards", _worker_metrics(tick))
        data = tick + (b'dwe_world_work_tick_roster_cold_shards_total{kind="shards_shared"} 128\n'
                       b'dwe_world_work_tick_roster_cold_shards_total{kind="rows_copied"} 77\n'
                       b'dwe_world_work_roster_cold_cache_rows 11875\n'
                       b'dwe_world_work_roster_cold_cache_encoded_bytes 12582912\n')
        metrics = _worker_metrics(data)
        self.assertEqual(metrics["work_tick_roster_cold_shards"], {"shards_shared": 128, "rows_copied": 77})
        self.assertEqual(metrics["work_tick_roster_cold_cache"], {"rows": 11_875, "encoded_bytes": 12_582_912})

    def test_deadline_sparse_projection_counters_and_timer_delay_are_separate(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("work_tick_deadline_index", _worker_metrics(tick))
        counters = {
            "attempt": 20, "success": 18, "deadline_rows": 9007199254740993, "recovery_rows": 2,
            "canonical_rows": 11, "projection_attempt": 7, "projection_success": 6,
        }
        data = "".join(f'dwe_world_work_tick_deadline_index_total{{kind="{name}"}} {value}\n'
                       for name, value in counters.items()).encode()
        data += (b"dwe_world_work_tick_oldest_due_seconds 0.0125\n"
                 b"dwe_world_event_timer_settlement_delay_seconds_count 3\n"
                 b"dwe_world_event_timer_settlement_delay_seconds_sum 0.75\n")
        metrics = _worker_metrics(tick + data)
        self.assertEqual(metrics["work_tick_deadline_index"], counters)
        self.assertEqual(metrics["work_tick_oldest_due"], {"seconds": 0.0125})
        self.assertEqual(metrics["event_timer_settlement_delay"], waits(timer=(3, .75)))
        metrics = _worker_metrics(tick + data + b'dwe_world_work_tick_deadline_index_total{kind="success"} 18\n')
        self.assertIsNone(metrics["work_tick_deadline_index"]["success"])

    def test_replica_lease_gauges_are_optional_and_preserve_zero(self):
        tick = b"dwe_world_ticks_total 20\ndwe_world_tick_failures_total 1\n"
        self.assertNotIn("replica_leases", _worker_metrics(tick))
        gauges = (
            b"dwe_world_retained_regions 1\n"
            b"dwe_world_retained_observer_refs 2\n"
            b"dwe_world_supplier_replica_leases 0\n"
        )
        self.assertEqual(_worker_metrics(tick + gauges)["replica_leases"], {
            "regions": 1, "observer_refs": 2, "supplier": 0,
        })
        repeated = gauges + b"dwe_world_supplier_replica_leases 1\n"
        self.assertIsNone(_worker_metrics(tick + repeated)["replica_leases"]["supplier"])

    def test_fused_work_read_duration_uses_the_formal_window(self):
        body = b"""dwe_world_ticks_total 20
dwe_world_tick_failures_total 1
dwe_world_work_tick_sample_stage_duration_seconds_count{stage="fused_read"} 3
dwe_world_work_tick_sample_stage_duration_seconds_sum{stage="fused_read"} 0.375
"""
        phases = _worker_metrics(body)["work_tick_sample"]
        self.assertEqual(phases, waits(fused_read=(3, .375)))
        rows = [
            sample(SECOND, 20, 1, work_tick_sample=phases),
            sample(9 * SECOND, 60, 1, work_tick_sample=waits(fused_read=(7, .875))),
        ]
        worker = summarize_worker_ticks(rows, WINDOW, ("node-0",))["workers"]["node-0"]
        self.assertEqual(worker["work_tick_sample"]["fused_read"],
                         {"status": "measured", "count": 4, "sum_seconds": .5, "mean_seconds": .125})

    def test_rates_cover_only_complete_scrapes_inside_workload(self):
        rows = [
            sample(-SECOND, 3, 1),
            sample(0, 5, 2),  # overlaps start
            sample(SECOND, 100, 5),
            sample(2 * SECOND, 80, 0, worker="node-1"),
            sample(9 * SECOND, 260, 13),
            sample(10 * SECOND, 280, 14),  # overlaps end
            sample(11 * SECOND, 300, 20),
        ]
        report = summarize_worker_ticks(iter(rows), WINDOW, ("node-0", "node-1"))
        worker = report["workers"]["node-0"]
        self.assertEqual(worker["status"], "measured")
        self.assertEqual(worker["samples"], 2)
        self.assertEqual((worker["attempts"], worker["failures"], worker["successes"]), (160, 8, 152))
        self.assertEqual(worker["covered_ns"], 8 * SECOND)
        self.assertEqual(worker["coverage"], 0.8)
        self.assertEqual((worker["attempt_hz"], worker["success_hz"]), (20, 19))
        self.assertEqual(report["workers"]["node-1"]["issue"], "insufficient_samples")
        gate = check_worker_tick_gate(report, 20)
        self.assertEqual(len(gate["failures"]), 2)
        self.assertEqual(check_worker_tick_gate({"workers": {"node-0": worker}}, 19)["failures"], [])

    def test_gate_checks_restarts_missing_data_errors_and_partial_coverage(self):
        cases = {
            "counter_reset": [
                sample(SECOND, 100, 1), sample(5 * SECOND, 1, 0), sample(9 * SECOND, 101, 2),
            ],
            "insufficient_samples": [
                sample(SECOND, 10, 0), sample(2 * SECOND, 0, 0, error="unavailable"),
            ],
            "unordered_samples": [
                sample(5 * SECOND, 60, 0), sample(SECOND, 100, 0),
            ],
            "inconsistent_counter_delta": [
                sample(SECOND, 100, 10), sample(9 * SECOND, 105, 16),
            ],
            "inconsistent_clock_window": [
                sample(SECOND, 100, 10),
                sample(9 * SECOND, 150, 14, started_monotonic_ns=39 * SECOND, ended_monotonic_ns=39 * SECOND),
            ],
        }
        for expected, rows in cases.items():
            with self.subTest(expected=expected):
                report = summarize_worker_ticks(rows, WINDOW, ("node-0",))
                self.assertEqual(report["workers"]["node-0"]["issue"], expected)
                self.assertEqual(len(check_worker_tick_gate(report, 15)["failures"]), 1)
        report = summarize_worker_ticks([sample(SECOND, 0, 0)], {"workload": {"elapsed_ns": 1}}, ("node-0",))
        self.assertEqual(report["workers"]["node-0"]["issue"], "workload_window_unavailable")
        short = summarize_worker_ticks([sample(3 * SECOND, 0, 0), sample(4 * SECOND, 500, 0)], WINDOW, ("node-0",))
        self.assertIn("coverage", check_worker_tick_gate(short, 15)["failures"][0])
        rows = [sample(SECOND, 0, 0), sample(2 * SECOND, 0, 0, error="request failed"), sample(9 * SECOND, 200, 0)]
        report = summarize_worker_ticks(rows, WINDOW, ("node-0",))
        self.assertIn("1 scrape errors", check_worker_tick_gate(report, 15)["failures"][0])

    def test_motion_means_use_same_window_and_keep_legacy_workers_compatible(self):
        rows = [
            sample(0, 0, 0, motion_lock_wait=waits(tick=(1, .125), command=(1, .25))),
            sample(SECOND, 100, 0, motion_lock_wait=waits(tick=(20, 2.0), command=(30, 4.0))),
            sample(SECOND, 100, 0, worker="node-1"),
            sample(5 * SECOND, 180, 0, motion_lock_wait=waits(tick=(24, 2.5), command=(42, 4.25))),
            sample(9 * SECOND, 260, 0, motion_lock_wait=waits(tick=(36, 4.0), command=(46, 5.0))),
            sample(9 * SECOND, 260, 0, worker="node-1"),
            sample(10 * SECOND, 300, 0, motion_lock_wait=waits(tick=(80, 8.0), command=(80, 8.0))),
        ]
        report = summarize_worker_ticks(rows, WINDOW, ("node-0", "node-1"))
        self.assertEqual(report["workers"]["node-0"]["motion_lock_wait"], {
            "tick": {"status": "measured", "count": 16, "sum_seconds": 2, "mean_seconds": .125},
            "command": {"status": "measured", "count": 16, "sum_seconds": 1, "mean_seconds": .0625},
        })
        self.assertNotIn("motion_lock_wait", report["workers"]["node-1"])
        self.assertEqual(check_worker_tick_gate(report, 18)["failures"], [])

    def test_independent_event_rates_share_the_tick_window(self):
        rows = [
            sample(0, 0, 0, event_polls={"attempts": 10, "failures": 0}),
            sample(SECOND, 100, 0, event_polls={"attempts": 9007199254740993, "failures": 3}),
            sample(SECOND, 100, 0, worker="node-1"),
            sample(9 * SECOND, 260, 0, event_polls={"attempts": 9007199254741313, "failures": 11}),
            sample(9 * SECOND, 260, 0, worker="node-1"),
            sample(10 * SECOND, 300, 0, event_polls={"attempts": 9007199254741500, "failures": 20}),
        ]
        summary = summarize_worker_ticks(rows, {**WINDOW, "hybrid_event_interval_ns": 25_000_000}, ("node-0", "node-1"))
        self.assertEqual(summary["hybrid_event_interval_ns"], 25_000_000)
        self.assertEqual(summary["workers"]["node-0"]["event_polls"], {
            "status": "measured", "attempts": 320, "failures": 8, "successes": 312,
            "attempt_hz": 40, "success_hz": 39,
        })
        self.assertEqual(summary["workers"]["node-1"]["event_polls"],
                         {"status": "unavailable", "issue": "missing_or_invalid_samples"})
        self.assertEqual(check_worker_tick_gate(summary, 20)["failures"], [])

    def test_invalid_optional_event_rates_do_not_fail_tick_gate(self):
        first = sample(SECOND, 100, 0, event_polls={"attempts": 100, "failures": 1})
        for issue, final in (
            ("counter_reset", {"attempts": 1, "failures": 0}),
            ("inconsistent_counter_delta", {"attempts": 100, "failures": 2}),
            ("missing_or_invalid_samples", {"attempts": 150}),
            ("missing_or_invalid_samples", None),
        ):
            with self.subTest(issue=issue, final=final):
                rows = [first, sample(9 * SECOND, 260, 0, event_polls=final)]
                summary = summarize_worker_ticks(rows, WINDOW, ("node-0",))
                self.assertEqual(summary["workers"]["node-0"]["event_polls"], {"status": "unavailable", "issue": issue})
                self.assertEqual(check_worker_tick_gate(summary, 20)["failures"], [])

    def test_motion_wait_anomalies_do_not_change_tick_gate(self):
        cases = (
            ("counter_reset", waits(tick=(1, 2.5), command=(10, 1.0))),
            ("counter_reset", waits(tick=(12, .5), command=(10, 1.0))),
            ("missing_or_invalid_samples", {"tick": None, **waits(command=(10, 1.0))}),
            ("missing_or_invalid_samples", waits(command=(10, 1.0))),
        )
        for issue, middle in cases:
            with self.subTest(middle=middle):
                rows = [
                    sample(SECOND, 100, 0, motion_lock_wait=waits(tick=(10, 1.0), command=(10, 1.0))),
                    sample(5 * SECOND, 180, 0, motion_lock_wait=middle),
                    sample(9 * SECOND, 260, 0, motion_lock_wait=waits(tick=(18, 3.0), command=(10, 1.0))),
                ]
                report = summarize_worker_ticks(rows, WINDOW, ("node-0",))
                measured = report["workers"]["node-0"]["motion_lock_wait"]
                self.assertEqual(measured["tick"], {"status": "unavailable", "issue": issue})
                self.assertEqual(measured["command"],
                                 {"status": "measured", "count": 0, "sum_seconds": 0, "mean_seconds": None})
                self.assertEqual(check_worker_tick_gate(report, 18)["failures"], [])

    def test_untrusted_motion_wait_windows_omit_means(self):
        first = sample(SECOND, 100, 0, motion_lock_wait=waits(tick=(10, 1.0)))
        inconsistent = sample(9 * SECOND, 260, 0, motion_lock_wait=waits(tick=(10, 2.0)))
        report = summarize_worker_ticks([first, inconsistent], WINDOW, ("node-0",))
        self.assertEqual(report["workers"]["node-0"]["motion_lock_wait"]["tick"],
                         {"status": "unavailable", "issue": "inconsistent_counter_delta"})
        rows = [
            first,
            sample(5 * SECOND, 180, 0, error="request failed"),
            sample(9 * SECOND, 260, 0, motion_lock_wait=waits(tick=(20, 3.0))),
        ]
        report = summarize_worker_ticks(rows, WINDOW, ("node-0",))
        self.assertEqual(report["workers"]["node-0"]["motion_lock_wait"]["tick"],
                         {"status": "unavailable", "issue": "missing_or_invalid_samples"})

    def test_stage_means_and_issues_are_isolated_in_cadence_window(self):
        first = waits(sample=(20, 4.0), motion_batch=(20, 2.0), entity_jobs=(20, 4.0), publish=(20, 2.0))
        refs = waits(sample=(28, 6.0), motion_batch=(28, 3.0), entity_jobs=(28, 6.0), publish=(20, 2.0))
        reset = {**refs, "entity_jobs": {"count": 1, "sum_seconds": .25}}
        stale = waits(sample=(1, .125), motion_batch=(1, .125), entity_jobs=(1, .125), publish=(1, .125))
        rows = [
            sample(0, 0, 0, durable_tick_stages=stale),
            sample(SECOND, 100, 0, durable_tick_stages=first, motion_lock_wait=waits(tick=(20, 1.0))),
            sample(SECOND, 100, 0, worker="old"),
            sample(5 * SECOND, 180, 0, durable_tick_stages=reset, motion_lock_wait=waits(tick=(24, 1.5))),
            sample(9 * SECOND, 260, 0, durable_tick_stages=refs, motion_lock_wait=waits(tick=(28, 2.0))),
            sample(9 * SECOND, 260, 0, worker="old"),
            sample(10 * SECOND, 300, 0, durable_tick_stages=stale),
        ]
        report = summarize_worker_ticks(rows, WINDOW, ("node-0", "old"))
        measured = report["workers"]["node-0"]
        self.assertEqual(measured["covered_ns"], 8 * SECOND)
        self.assertEqual(measured["durable_tick_stages"], {
            "sample": {"status": "measured", "count": 8, "sum_seconds": 2, "mean_seconds": .25},
            "motion_batch": {"status": "measured", "count": 8, "sum_seconds": 1, "mean_seconds": .125},
            "entity_jobs": {"status": "unavailable", "issue": "counter_reset"},
            "publish": {"status": "measured", "count": 0, "sum_seconds": 0, "mean_seconds": None},
        })
        self.assertEqual(measured["motion_lock_wait"],
                         {"tick": {"status": "measured", "count": 8, "sum_seconds": 1, "mean_seconds": .125}})
        self.assertNotIn("durable_tick_stages", report["workers"]["old"])
        self.assertEqual(check_worker_tick_gate(report, 18)["failures"], [])

    def test_handoff_stages_and_prepare_parts_share_the_tick_window(self):
        def worker_row(at, attempts, mul, details=True):
            metrics = [f"dwe_world_ticks_total {attempts}", "dwe_world_tick_failures_total 0"]
            for family, label, timings in (
                ("stage", "stage", {"prepare": 8, "peer_ready": 4, "commit": 4, "peer_activate": 2}),
                ("prepare", "part", {"stripe_wait": 2, "authority_store": 4} if details else {}),
            ):
                prefix = f"dwe_world_handoff_batch_{family}_duration_seconds"
                for name, total in timings.items():
                    metrics.append(f'{prefix}_count{{{label}="{name}"}} {8 * mul}')
                    metrics.append(f'{prefix}_sum{{{label}="{name}"}} {total * mul}')
            return sample(at, attempts, 0) | _worker_metrics("\n".join(metrics).encode())

        rows = [worker_row(0, 0, 0), worker_row(SECOND, 100, 1),
                worker_row(9 * SECOND, 260, 3), worker_row(10 * SECOND, 300, 10)]
        report = summarize_worker_ticks(rows, WINDOW, ("node-0",))
        result = report["workers"]["node-0"]
        self.assertEqual(result["handoff_batch_stages"], {
            "prepare": {"status": "measured", "count": 16, "sum_seconds": 16, "mean_seconds": 1.0},
            "peer_ready": {"status": "measured", "count": 16, "sum_seconds": 8, "mean_seconds": .5},
            "commit": {"status": "measured", "count": 16, "sum_seconds": 8, "mean_seconds": .5},
            "peer_activate": {"status": "measured", "count": 16, "sum_seconds": 4, "mean_seconds": .25},
        })
        self.assertEqual(result["handoff_batch_prepare"], {
            "stripe_wait": {"status": "measured", "count": 16, "sum_seconds": 4, "mean_seconds": .25},
            "authority_store": {"status": "measured", "count": 16, "sum_seconds": 8, "mean_seconds": .5},
        })
        rows[1] = worker_row(SECOND, 100, 1, details=False)
        partial = summarize_worker_ticks(rows, WINDOW, ("node-0",))
        self.assertEqual(partial["workers"]["node-0"]["handoff_batch_stages"], result["handoff_batch_stages"])
        self.assertEqual(partial["workers"]["node-0"]["handoff_batch_prepare"]["stripe_wait"],
                         {"status": "unavailable", "issue": "missing_or_invalid_samples"})
        self.assertEqual(check_worker_tick_gate(partial, 18)["failures"], [])


if __name__ == "__main__":
    unittest.main()
