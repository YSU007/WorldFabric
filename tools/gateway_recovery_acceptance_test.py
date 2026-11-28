import copy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from gateway_recovery_acceptance import (
    AcceptanceHTTPStatus, Client, audit_counts, fault_marker, timed_probe, verify_cutover, verify_gateway_scope, verify_initial,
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
        self.assertNotIn("session", capture.getvalue())
        with mock.patch("gateway_recovery_acceptance.request",
                        side_effect=AcceptanceHTTPStatus("http://localhost", "/v1/observe", 409, "resync_required")):
            with self.assertRaises(AcceptanceHTTPStatus):
                timed_probe(lambda: client.observe({}, 1), "view", capture)
        conflict = json.loads(capture.getvalue().splitlines()[-1])
        self.assertEqual((conflict["outcome"], conflict["code"]), ("http_409", "resync_required"))

    def test_validates_original_reliable_baseline_and_position(self):
        before, _ = self.snapshots()
        client = Client("http://localhost", "session", before["entity"])
        response = {"position_sequence": 1, "reliable": {"sequence": 1, "reset": True}, "positions": [
            {"entity": 7, "version": before["view_version"], "position": {"x": -8, "y": 0}},
        ]}
        with mock.patch("gateway_recovery_acceptance.request", return_value=json.dumps(response).encode()):
            self.assertTrue(client.observe(before, 1))
        response["position_sequence"] += 1
        response["reliable"]["sequence"] += 1
        with mock.patch("gateway_recovery_acceptance.request", return_value=json.dumps(response).encode()):
            with self.assertRaisesRegex(ValueError, "reset its acknowledged reliable stream"):
                client.observe(before, 1)


if __name__ == "__main__":
    unittest.main()
