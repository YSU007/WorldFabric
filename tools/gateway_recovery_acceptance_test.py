import copy
import errno
import io
import json
from pathlib import Path
import ssl
from types import SimpleNamespace
import tempfile
import unittest
from unittest import mock
from urllib.error import HTTPError, URLError

from gateway_recovery_acceptance import (
    AcceptanceHTTPStatus, Client, audit_counts, collect_cutover, fault_marker, fixture_held_actor, inspect, operation_id,
    timed_probe, verify_cutover, verify_gateway_scope, verify_initial,
)


class RecoveryTests(unittest.TestCase):
    def snapshots(self):
        hold = {"id": "hold", "found": True, "outcome": "applied", "owner": "west", "epoch": 11, "revision": 29}
        before = {"entity": 7, "epoch": 11, "record_revision": 29, "version": 3, "view_version": 1,
                  "cell": "west", "node": "west", "deleted": False, "position": {"X": -8, "Y": 0},
                  "velocity": {"X": 0, "Y": 0}, "receipts": [hold, {"id": "resume", "found": False}]}
        after = copy.deepcopy(before)
        after.update(node="spare", epoch=12, record_revision=33)
        after["receipts"][-1].update(found=True, outcome="applied", owner="spare", epoch=12, revision=33)
        return before, after

    def test_requires_receipts_and_exact_cutover(self):
        before, after = self.snapshots()
        verify_initial(before, "west", "west")
        verify_cutover(before, after, "spare")
        lost = copy.deepcopy(after)
        lost["receipts"][0] = {"id": "hold", "found": False}
        self.assertEqual(audit_counts(before, lost), {"acknowledged_before": 1, "retained": 0, "lost": 1, "changed": 0})
        with self.assertRaisesRegex(ValueError, "lost or changed"):
            verify_cutover(before, lost, "spare")
        altered = copy.deepcopy(after)
        altered["receipts"][0]["revision"] += 1
        self.assertEqual(audit_counts(before, altered)["changed"], 1)
        with self.assertRaisesRegex(ValueError, "lost or changed"):
            verify_cutover(before, altered, "spare")
        after["receipts"][-1]["owner"] = "west"
        with self.assertRaisesRegex(ValueError, "fresh input"):
            verify_cutover(before, after, "spare")

    def test_rejects_wrong_gateway_scope_before_join(self):
        endpoint, token = "http://localhost", "join"
        scope = {"world": "isolated", "space": "overworld"}
        with mock.patch("gateway_recovery_acceptance.request", return_value=b'{"world":"another","space":"overworld"}') as request:
            with self.assertRaisesRegex(ValueError, "scope does not match"):
                verify_gateway_scope(endpoint, token, scope, 1)
        request.assert_called_once_with(endpoint, "/v1/scope", token, limit=4096, timeout=1)

    def test_receipt_capture_forwards_configured_authority_tls(self):
        args = SimpleNamespace(worldctl=Path("/tools/worldctl"), store=["https://127.0.0.1:2379"],
                               store_tls_args=("-store-ca-file", "/store/root.pem", "-store-cert-file", "/store/audit.pem",
                                               "-store-key-file", "/store/audit.key"))
        before, _ = self.snapshots()
        inputs = ("hold", "resume")
        receipt_ids = tuple(operation_id(before["entity"], input_id) for input_id in inputs)
        for receipt, receipt_id in zip(before["receipts"], receipt_ids, strict=True):
            receipt["id"] = receipt_id
        result = SimpleNamespace(returncode=0, stdout=json.dumps(before).encode())
        with mock.patch("gateway_recovery_acceptance.subprocess.run", return_value=result) as run:
            self.assertEqual(inspect(args, {"world": "isolated", "space": "overworld"}, before["entity"], inputs), before)
        run.assert_called_once_with([
            str(args.worldctl), "inspect-operations", "-world", "isolated", "-space", "overworld",
            "-store", args.store[0], "-entity", "7", "-timeout", "5s", *args.store_tls_args,
            "-operation", receipt_ids[0], "-operation", receipt_ids[1],
        ], capture_output=True, timeout=7, check=False)

    def test_compact_receipt_capture_explicitly_selects_the_compact_reader(self):
        args = SimpleNamespace(worldctl=Path("/tools/worldctl"), store=["http://127.0.0.1:2379"], store_tls_args=())
        before, _ = self.snapshots()
        inputs = ("hold", "resume")
        receipt_ids = tuple(operation_id(before["entity"], input_id) for input_id in inputs)
        for receipt, receipt_id in zip(before["receipts"], receipt_ids, strict=True):
            receipt["id"] = receipt_id
        result = SimpleNamespace(returncode=0, stdout=json.dumps(before).encode())
        mesh = {"world": "isolated", "space": "overworld", "sticky_motion_pages": True}
        with mock.patch("gateway_recovery_acceptance.subprocess.run", return_value=result) as run:
            self.assertEqual(inspect(args, mesh, 7, inputs), before)
        run.assert_called_once_with([
            str(args.worldctl), "inspect-operations", "-world", "isolated", "-space", "overworld",
            "-store", args.store[0], "-entity", "7", "-timeout", "5s", "-sticky-motion-pages",
            "-operation", receipt_ids[0], "-operation", receipt_ids[1],
        ], capture_output=True, timeout=7, check=False)

    def test_nonce_must_belong_to_this_run(self):
        with tempfile.TemporaryDirectory() as folder:
            marker = Path(folder, "fault-applied")
            self.assertFalse(fault_marker(marker, "current"))
            marker.write_bytes(b"previous\n")
            with self.assertRaisesRegex(ValueError, "this run"):
                fault_marker(marker, "current")
            marker.write_bytes(b"current\n")
            self.assertTrue(fault_marker(marker, "current"))

    def test_marks_only_transient_status(self):
        capture = io.StringIO()
        with mock.patch("gateway_recovery_acceptance.request",
                        side_effect=AcceptanceHTTPStatus("http://localhost", "/v1/input", 503)):
            client = Client("http://localhost", "session", 7)
            outcome, end = timed_probe(lambda: client.input("retry", {"X": 0, "Y": 0}, 1), "input", capture)
        self.assertEqual(outcome, "http_503")
        row = json.loads(capture.getvalue())
        self.assertGreaterEqual(end, row["start_ns"])
        self.assertNotIn("frame", row)
        self.assertNotIn("session", capture.getvalue())
        with mock.patch("gateway_recovery_acceptance.request",
                        side_effect=AcceptanceHTTPStatus("http://localhost", "/v1/observe", 409, "resync_required")):
            with self.assertRaises(AcceptanceHTTPStatus):
                timed_probe(lambda: client.observe({}, 1), "view", capture)
        conflict = json.loads(capture.getvalue().splitlines()[-1])
        self.assertEqual((conflict["outcome"], conflict["code"]), ("http_409", "resync_required"))

    def test_session_busy_is_fatal_outside_permitted_gateway_probes(self):
        for phase, status, code, after_permit in (
            ("initial_view", 429, "session_busy", False),
            ("view_before_permit", 429, "session_busy", False),
            ("view", 429, "session_busy", False),
            ("fresh_input", 429, "session_busy", False),
            ("source_health", 429, "session_busy", True),
            ("gateway_health", 429, "session_busy", True),
            ("input", 429, "session_busy", True),
            ("view", 429, None, True),
            ("fresh_input", 429, "capacity", True),
            ("fresh_input", 503, "session_busy", True),
        ):
            with self.subTest(phase=phase, status=status, code=code, after_permit=after_permit):
                capture = io.StringIO()
                rejected = AcceptanceHTTPStatus("http://localhost", "/probe", status, code)
                with self.assertRaises(AcceptanceHTTPStatus):
                    timed_probe(mock.Mock(side_effect=rejected), phase, capture, after_permit=after_permit)
                row = json.loads(capture.getvalue())
                self.assertEqual((row["outcome"], row.get("code")), (f"http_{status}", code))

    def test_cutover_retries_only_bounded_busy_probes_with_original_input(self):
        class OK(io.BytesIO):
            status = 200

        before, _ = self.snapshots()
        actor = before["entity"]
        args = SimpleNamespace(arm_timeout=1, recovery_timeout=45, request_timeout=2, probe_ms=100,
                               source="west", successor="spare", source_endpoint="http://localhost:9002",
                               successor_endpoint="http://localhost:9003")
        nonce = "test-run"
        fresh = nonce + "-resumed"
        inputs = []
        now_ns = 1_000_000_000

        def advance(seconds):
            nonlocal now_ns
            now_ns += round(seconds * 1_000_000_000)

        def frame(sequence, reliable):
            return {"position_sequence": sequence, "reliable": reliable, "positions": [
                {"entity": actor, "version": before["view_version"], "position": {"x": -8, "y": 0}},
            ]}

        busy = {"code": "session_busy", "message": "private response detail"}
        responses = iter([
            ("/v1/observe", 200, frame(1, {"sequence": 1, "reset": True})),
            ("/healthz", ConnectionError, None),
            ("/v1/observe", TimeoutError, None),
            ("/v1/input", 429, busy),
            ("/v1/observe", 429, busy),
            ("/v1/input", 200, {}),
            ("/v1/observe", 200, frame(2, None)),
        ])

        def open_request(request, *, timeout):
            path, status, data = next(responses)
            self.assertEqual(request.selector, path)
            self.assertGreater(timeout, 0)
            self.assertLessEqual(timeout, args.request_timeout)
            if path == "/v1/input":
                inputs.append(json.loads(request.data))
            advance(0.25)
            if status in (ConnectionError, TimeoutError):
                raise status()
            payload = json.dumps(data).encode()
            if status == 429:
                raise HTTPError(request.full_url, status, "busy", None, io.BytesIO(payload))
            return OK(payload)

        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            (output / "fault-request").write_text(nonce)
            permit_wall_time = "2026-12-02T10:00:01.123456+00:00"

            def capture_utc():
                row, = [json.loads(line) for line in samples.getvalue().splitlines()]
                self.assertEqual((row["phase"], row["outcome"]), ("view_before_permit", "ok"))
                self.assertFalse((output / "fault-permit.json").exists())
                return permit_wall_time

            def grant(path, record):
                self.assertEqual(record["permit_recorded_at"], permit_wall_time)
                self.assertEqual(record["permit_monotonic_ns"], now_ns)
                path.write_text(json.dumps(record))
                (output / "fault-applied").write_text(nonce)

            client = Client("http://localhost:9001", "session", actor)
            samples, timeline = io.StringIO(), {}
            with (mock.patch("remote_acceptance.OPENER.open", side_effect=open_request),
                  mock.patch("gateway_recovery_acceptance.save_json", side_effect=grant),
                  mock.patch("gateway_recovery_acceptance.utcnow", side_effect=capture_utc),
                  mock.patch("gateway_recovery_acceptance.time.monotonic_ns", side_effect=lambda: now_ns),
                  mock.patch("gateway_recovery_acceptance.time.sleep", side_effect=advance)):
                timings = collect_cutover(args, output, nonce, client, before, fresh, samples, timeline, lambda: ({}, {}))
        self.assertEqual(inputs, [{"id": fresh, "velocity": {"X": 0, "Y": 0}}] * 2)
        rows = [json.loads(line) for line in samples.getvalue().splitlines()]
        self.assertEqual([(row["phase"], row["outcome"], row.get("code")) for row in rows], [
            ("view_before_permit", "ok", None),
            ("source_health", "transport_unavailable", None),
            ("view", "transport_unavailable", None),
            ("fresh_input", "http_429", "session_busy"),
            ("view", "http_429", "session_busy"),
            ("fresh_input", "ok", None),
            ("view", "ok", None),
        ])
        self.assertEqual(timeline["first_recovered_input_ns"], rows[-2]["end_ns"])
        self.assertEqual(timeline["first_recovered_view_ns"], rows[-1]["end_ns"])
        self.assertEqual(timings["client_recovery_upper_bound_ns"], rows[-1]["end_ns"] - timeline["fault_permit_ns"])
        self.assertNotIn("private response detail", samples.getvalue())

    def test_proxy_eof_is_transport_loss_but_tls_verification_errors_are_fatal(self):
        tls_eof = ssl.SSLEOFError(8, "peer closed before TLS handshake")
        tls_invalid = ssl.SSLCertVerificationError(1, "certificate identity mismatch")
        for wrap in (lambda error: error, URLError):
            with self.subTest(wrap=wrap):
                capture = io.StringIO()
                closed = mock.Mock(side_effect=wrap(tls_eof))
                self.assertEqual(timed_probe(closed, "source_health", capture)[0], "transport_unavailable")
                self.assertEqual(json.loads(capture.getvalue())["outcome"], "transport_unavailable")
                invalid = mock.Mock(side_effect=wrap(tls_invalid))
                with self.assertRaises((ssl.SSLCertVerificationError, URLError)):
                    timed_probe(invalid, "source_health", capture)

    def test_route_unreachable_reports_transport_loss_and_other_socket_errors_fail(self):
        for wrap in (lambda error: error, URLError):
            for errnum in (errno.EHOSTUNREACH, errno.EHOSTDOWN, errno.ENETUNREACH, errno.ENETDOWN):
                with self.subTest(wrap=wrap, errnum=errnum):
                    capture = io.StringIO()
                    denied = mock.Mock(side_effect=wrap(OSError(errnum, "no route to target")))
                    self.assertEqual(timed_probe(denied, "source_health", capture)[0], "transport_unavailable")
                    self.assertEqual(json.loads(capture.getvalue())["outcome"], "transport_unavailable")
            for unexpected in (errno.EINVAL, errno.EACCES):
                with self.subTest(wrap=wrap, unexpected=unexpected):
                    invalid = mock.Mock(side_effect=wrap(OSError(unexpected, "local probe error")))
                    with self.assertRaises(OSError):
                        timed_probe(invalid, "source_health", io.StringIO())

    def test_local_fixture_moves_the_held_actor_then_registers_the_exact_deadline(self):
        west = {"cell": "west", "bounds": {"Min": {"X": -10, "Y": 0}, "Max": {"X": 0, "Y": 10}}}
        east = {"cell": "east", "bounds": {"Min": {"X": 0, "Y": 0}, "Max": {"X": 10, "Y": 10}}}
        args = SimpleNamespace(local_smoke=True, fixture_placement="sticky", fixture_timer_at_ns=1_700_000_090_000_000_123,
                               source_endpoint="http://127.0.0.1:9999", request_timeout=1)
        config = {"world": "dwe-linux-recovery-fixture", "durable_sticky_ownership": True,
                  "client_token": "fixture-client", "assignments": [west, east]}
        with (mock.patch("gateway_recovery_acceptance.time.time_ns", return_value=0),
              mock.patch("gateway_recovery_acceptance.request") as request):
            result = fixture_held_actor(args, config, west, 7, "run")
            self.assertEqual(result["spatial_cell"], "east")
            self.assertEqual(result["position"], {"X": 5, "Y": 5})
            move, timer = [call.args for call in request.call_args_list]
            self.assertEqual((move[1], move[3]["command"]["Vector"]), ("/v2/command", result["position"]))
            self.assertEqual((timer[1], timer[3]["id"], timer[3]["at"]),
                             ("/v2/timer", result["timer_id"], "2023-11-14T22:14:50.000000123Z"))
            for changes in ({"local_smoke": False}, {"fixture_placement": "coupled"}):
                with self.subTest(changes=changes):
                    with self.assertRaisesRegex(ValueError, "isolated Linux recovery fixture"):
                        fixture_held_actor(SimpleNamespace(**(vars(args) | changes)), config, west, 7, "run")
            self.assertEqual(request.call_count, 2)

    def test_validates_original_reliable_baseline_and_position(self):
        before, _ = self.snapshots()
        client = Client("http://localhost", "session", before["entity"])
        response = {"position_sequence": 1, "reliable": {"sequence": 1, "reset": True}, "positions": [
            {"entity": 7, "version": before["view_version"], "position": {"x": -8, "y": 0}},
            {"entity": 8, "version": 12, "position": {"x": -3, "y": 2}},
        ]}
        capture = io.StringIO()
        with mock.patch("gateway_recovery_acceptance.request", return_value=json.dumps(response).encode()):
            self.assertEqual(timed_probe(lambda: client.observe(before, 1), "initial_view", capture)[0], "ok")
        self.assertEqual(json.loads(capture.getvalue())["frame"], {
            "position_sequence": 1, "reliable": {"sequence": 1, "reset": True},
            "actor_update": {"entity": 7, "version": before["view_version"], "position": before["position"]},
        })
        response["position_sequence"] += 1
        response["reliable"]["sequence"] += 1
        with mock.patch("gateway_recovery_acceptance.request", return_value=json.dumps(response).encode()):
            with self.assertRaisesRegex(ValueError, "reset its acknowledged reliable stream"):
                client.observe(before, 1)
        response.update(position_sequence=3, reliable=None, positions=[])
        capture = io.StringIO()
        with mock.patch("gateway_recovery_acceptance.request", return_value=json.dumps(response).encode()):
            self.assertEqual(timed_probe(lambda: client.observe(before, 1), "view", capture)[0], "incomplete")
        self.assertEqual(json.loads(capture.getvalue())["frame"],
                         {"position_sequence": 3, "reliable": None, "actor_update": None})


if __name__ == "__main__":
    unittest.main()
