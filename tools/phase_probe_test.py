from collections import Counter
import http.client
from itertools import combinations
import io
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import unittest

from phase_probe import Capture, OPERATIONS, Server, extract_spans, summarize


NANOS = 1_000_000
PERIOD = 50 * NANOS
BASE = 1_795_823_613_732_610_000
WORKERS = ("aaaaaaaa-aaaa-4aaa-aaaa-aaaaaaaaaaaa", "bbbbbbbb-bbbb-4bbb-bbbb-bbbbbbbbbbbb")


def wire_span(name, tick, span, start, duration, parent=None):
    value = {
        "name": name, "traceId": f"{tick:032x}", "spanId": f"{span:016x}",
        "startTimeUnixNano": str(start), "endTimeUnixNano": str(start + duration),
        "attributes": [{"key": "irrelevant", "value": {"stringValue": "private-marker"}}],
    }
    if parent is not None:
        value["parentSpanId"] = f"{parent:016x}"
    return value


def payload(worker, spans, service="worldd"):
    return {"resourceSpans": [{
        "resource": {"attributes": [
            {"key": "service.name", "value": {"stringValue": service}},
            {"key": "service.instance.id", "value": {"stringValue": worker}},
        ]},
        "scopeSpans": [{"spans": spans}],
    }]}


def fixture(directory, shift):
    capture_dir = directory / "capture"
    capture_dir.mkdir()
    records = []
    with (capture_dir / "spans.jsonl").open("wb") as output:
        capture = Capture(output, 100)
        for index, worker in enumerate(WORKERS):
            for number in range(3):
                tick = 1 + index * 10 + number
                start = BASE + 5 * NANOS + number * PERIOD + shift * index
                spans = [wire_span(OPERATIONS[0], tick, 1, start, 10 * NANOS),
                         wire_span(OPERATIONS[1], tick, 2, start + NANOS, 3 * NANOS, 1),
                         wire_span(OPERATIONS[2], tick, 3, start + 5 * NANOS, 2 * NANOS, 1)]
                rows, total = extract_spans(payload(worker, list(reversed(spans))))
                capture.accept(rows, total)
                records.extend(rows)
        orphan = wire_span(OPERATIONS[1], 100, 3, BASE + NANOS, NANOS, 4)
        capture.accept(*extract_spans(payload(WORKERS[0], [orphan])))
        outside = wire_span(OPERATIONS[0], 101, 1, BASE - NANOS, 2 * NANOS)
        capture.accept(*extract_spans(payload(WORKERS[0], [outside])))
    (capture_dir / "capture.json").write_text(json.dumps({"schema": 1, **capture.counters}))
    report = directory / "report.json"
    report.write_text(json.dumps({"workload_started_unix_ns": BASE,
                                  "workload_ended_unix_ns": BASE + 3 * PERIOD,
                                  "tick_interval_ns": PERIOD, "world_nodes": 2}))
    return summarize(capture_dir, report, PERIOD, 5 * NANOS, 2 * NANOS), records


class PhaseProbeTest(unittest.TestCase):
    def test_receiver_and_summary_cli(self):
        with TemporaryDirectory() as path:
            directory = Path(path)
            script = Path(__file__).with_name("phase_probe.py")
            capture = directory / "cli-capture"
            with subprocess.Popen([sys.executable, "-B", str(script), "receive", "--output", str(capture), "--seconds", "1"],
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
                endpoint = process.stdout.readline().strip()
                self.assertTrue(endpoint.startswith("http://127.0.0.1:"), endpoint)
                port = int(endpoint.removeprefix("http://127.0.0.1:").removesuffix("/v1/traces"))
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
                try:
                    body = payload(WORKERS[0], [wire_span(OPERATIONS[0], 1, 1, BASE, 10 * NANOS),
                                                wire_span(OPERATIONS[1], 1, 2, BASE + NANOS, NANOS, 1),
                                                wire_span(OPERATIONS[2], 1, 3, BASE + 3 * NANOS, NANOS, 1)])
                    connection.request("POST", "/v1/traces", json.dumps(body), {"Content-Type": "application/json"})
                    response = connection.getresponse()
                    self.assertEqual((response.status, response.read()), (200, b"{}"))
                    _, err = process.communicate(timeout=4)
                    self.assertEqual(process.returncode, 0, err)
                finally:
                    connection.close()
            report = directory / "report.json"
            report.write_text(json.dumps({"workload_started_unix_ns": BASE, "workload_ended_unix_ns": BASE + PERIOD,
                                          "tick_interval_ns": PERIOD, "world_nodes": 1}))
            result = subprocess.check_output([sys.executable, "-B", str(script), "summarize", "--capture", str(capture),
                                              "--report", str(report), "--period-ns", str(PERIOD)])
            summary = json.loads(result)
            self.assertEqual(summary["issues"], [])
            self.assertEqual(summary["observed_tick_instances"], 1)
            self.assertEqual(summary["operations"][OPERATIONS[2]]["spans"], 1)

    def test_phase_and_interval_metrics(self):
        for shift in (0, 25 * NANOS):
            with self.subTest(shift=shift), TemporaryDirectory() as path:
                report, records = fixture(Path(path), shift)
                self.assertEqual(report["issues"], [])
                self.assertEqual(report["unbound_stage_spans_in_window"], 1)
                self.assertEqual(report["observed_tick_instances"], 2)
                for name, duration_ms in zip(OPERATIONS, (10, 3, 2), strict=True):
                    spans = [row for row in records if row.name == name]
                    measured = report["operations"][name]
                    self.assertEqual(measured["spans"], 6)
                    self.assertEqual(measured["active_worker_ns"], 6 * duration_ms * NANOS)
                    self.assertEqual(measured["peak_concurrent_workers"], 1 if shift else 2)
                    self.assertEqual(measured["cross_worker_overlap_ns"], 0 if shift else 3 * duration_ms * NANOS)
                    self.assertEqual(measured["starts_with_cross_worker_peer"], 0 if shift else 6)
                    pairs = sum(a.instance != b.instance and abs(a.start_unix_ns - b.start_unix_ns) <= 2 * NANOS
                                for a, b in combinations(spans, 2))
                    self.assertEqual(measured["cross_worker_near_start_pairs"], 0 if shift else 3)
                    self.assertEqual(measured["cross_worker_near_start_pairs"], pairs)
                    occupied = []
                    for worker in WORKERS:
                        counts = measured["workers"][worker]["phase_bin_counts"]
                        self.assertEqual(Counter(counts), Counter({0: 9, 3: 1}))
                        occupied.append(counts.index(3))
                    self.assertEqual((occupied[1] - occupied[0]) % 10, 5 if shift else 0)

    def test_loopback_export_bounds_and_privacy(self):
        archive = io.BytesIO()
        capture = Capture(archive, 1)
        with Server(capture, 0) as server:
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
            thread.start()
            try:
                span = wire_span(OPERATIONS[0], 1, 1, BASE, NANOS)
                body = json.dumps(payload(WORKERS[0], [span]))
                connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=2)
                try:
                    def post(data):
                        connection.request("POST", "/v1/traces", data, {"Content-Type": "application/json"})
                        response = connection.getresponse()
                        self.assertEqual(response.read(), b"{}")
                        return response.status

                    self.assertEqual(post(body), 200)
                    self.assertEqual(post(json.dumps(payload(WORKERS[1], [span], "gatewayd"))), 200)
                    self.assertEqual(post(body), 503)
                    self.assertEqual(post("{bad-json"), 400)
                    connection.putrequest("POST", "/v1/traces")
                    connection.putheader("Content-Type", "application/json")
                    connection.putheader("Content-Length", "280000")
                    connection.endheaders()
                    self.assertEqual(connection.getresponse().status, 413)
                finally:
                    connection.close()
            finally:
                server.shutdown()
                thread.join()
        self.assertEqual(capture.counters["rows"], 1)
        self.assertEqual(capture.counters["ignored"], 1)
        self.assertEqual(capture.counters["limit_requests"], 1)
        self.assertEqual(capture.counters["invalid_requests"], 1)
        self.assertEqual(capture.counters["oversized_requests"], 1)
        self.assertNotIn(b"private-marker", archive.getvalue())


if __name__ == "__main__":
    unittest.main()
