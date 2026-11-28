import argparse
import io
import json
import ssl
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import multihost_tls_checkpoint_probe as probe


WEST = {"X": -4, "Y": 0}
EAST = {"X": 4, "Y": 0}
BOOTS = {"west": "west-boot", "east": "east-boot"}


def mesh():
    return {"world": "checkpoint", "space": "open", "secret": "test-peer", "client_token": "test-client",
            "assignments": [{"node": "west", "cell": "west", "bounds": {"Min": {"X": -8, "Y": -4}, "Max": {"X": 0, "Y": 4}}},
                            {"node": "east", "cell": "east", "bounds": {"Min": {"X": 0, "Y": -4}, "Max": {"X": 8, "Y": 4}}}]}


def authority(node, entity, epoch):
    return {"node": node, "cell": node, "entity": entity, "epoch": epoch, "endpoint": probe.origin(node),
            "incarnation": BOOTS[node]}


class MultihostCheckpointProbeTests(unittest.TestCase):
    def test_audit_selects_exact_keys_and_copies_unmodified_worldctl_json(self):
        raw = b'{ "snapshot_revision" : 33, "receipts" : [] }\n'
        stdout = SimpleNamespace(buffer=io.BytesIO())
        with (patch("multihost_tls_checkpoint_probe.scoped_mesh", return_value=mesh()),
              patch("multihost_tls_checkpoint_probe.resolved"),
              patch("multihost_tls_checkpoint_probe.subprocess.run", return_value=subprocess.CompletedProcess([], 0, raw)) as call,
              patch("sys.stdout", stdout)):
            probe.main(["audit", "--entities", "11,23"])
        self.assertEqual(stdout.buffer.getvalue(), raw)
        command = call.call_args.args[0]
        self.assertEqual(command, [
            "/fixture/bin/worldctl", "inspect-receipts", "-world", "checkpoint", "-space", "open",
            "-store", ",".join(probe.STORES), "-timeout", "5s", *probe.TLS_ARGS,
            "-receipt", "11:command:tls-checkpoint-before", "-receipt", "23:command:tls-checkpoint-after",
        ])
        self.assertEqual(call.call_args.kwargs["timeout"], 7)
        for invalid in ("1", "1,1", "01,2", "1,-2", "0,2", "1,18446744073709551616"):
            with self.subTest(invalid=invalid), self.assertRaises(argparse.ArgumentTypeError):
                probe.receipt_entities(invalid)

    def test_seed_binds_before_after_receipts_to_current_incarnations_and_ingress(self):
        for phase, entity in (("before", 1), ("after", 2)):
            command = f"tls-checkpoint-{phase}"
            key = "command:" + command
            missing = {"id": key, "found": False}
            receipt = {"id": key, "found": True, "outcome": "applied", "owner": "east",
                       "epoch": 2, "revision": 15, "version": 2, "view_version": 2}
            before = {"record_revision": 10}
            after = {"record_revision": 16, "epoch": 2, "version": 2, "view_version": 2}
            old = authority("west", entity, 1)
            new = authority("east", entity, 2)
            view = {"ID": entity, "Position": EAST}
            with (self.subTest(phase=phase), patch("multihost_tls_checkpoint_probe.request", side_effect=[
                       json.dumps(item).encode() for item in (old, new, [view])]) as http,
                  patch("multihost_tls_checkpoint_probe.inspect_witness", side_effect=[(before, missing), (after, receipt)]) as exact):
                result = probe.seed(mesh(), phase, object(), BOOTS)
                self.assertEqual(result["entity"], entity)
                self.assertEqual(result["operation"], key)
                self.assertEqual(result["source_worker_incarnation"], BOOTS["west"])
                self.assertEqual(result["target_worker_incarnation"], BOOTS["east"])
                self.assertEqual(result["receipt"], receipt)
            self.assertEqual([(call.args[0], call.args[1]) for call in http.call_args_list],
                             [(probe.origin("west"), path) for path in ("/v1/spawn", "/v2/command", "/v1/query")])
            self.assertEqual(http.call_args_list[0].args[3]["Position"], WEST)
            self.assertEqual(http.call_args_list[1].args[3], {
                "id": command, "command": {"Target": entity, "Kind": 1, "Vector": EAST},
            })
            self.assertEqual([call.args[3] for call in exact.call_args_list], [key, key])

    def test_seed_rejects_retired_source_incarnation_and_preexisting_receipt(self):
        old = authority("west", 1, 1)
        source = mesh()
        retired = {**old, "incarnation": "old-worker"}
        with (patch("multihost_tls_checkpoint_probe.request", return_value=json.dumps(retired).encode()) as req,
              self.assertRaisesRegex(probe.ProbeError, "ready west Worker")):
            probe.seed(source, "before", None, BOOTS)
        self.assertEqual(req.call_count, 1)
        found = {"id": "command:tls-checkpoint-before", "found": True}
        with (patch("multihost_tls_checkpoint_probe.request", return_value=json.dumps(old).encode()) as req,
              patch("multihost_tls_checkpoint_probe.inspect_witness", return_value=({}, found)),
              self.assertRaisesRegex(probe.ProbeError, "present before its move")):
            probe.seed(source, "before", None, BOOTS)
        self.assertEqual(req.call_count, 1)

    def test_reserve_does_not_read_or_start_workers(self):
        config = mesh()
        reservation = b'{"entity_id_floor":9}\n'
        out = io.StringIO()
        with (patch("multihost_tls_checkpoint_probe.scoped_mesh", return_value=config),
              patch("multihost_tls_checkpoint_probe.resolved") as dns,
              patch("multihost_tls_checkpoint_probe.worker_incarnations") as ready,
              patch("multihost_tls_checkpoint_probe.worldctl", return_value=reservation) as native,
              patch("sys.stdout", out)):
            probe.main(["reserve", "--floor", "7"])
        self.assertEqual(json.loads(out.getvalue()), {"requested_floor": 7, "reserved_floor": 9})
        dns.assert_called_once_with(probe.STORES)
        ready.assert_not_called()
        native.assert_called_once_with(config, "reserve-entity-ids", "-floor", "7")

    def test_resume_retains_old_view_and_requires_new_entity_without_reserving(self):
        config = mesh()
        retained = {"entity": 1, "owner": "east"}
        with (patch("multihost_tls_checkpoint_probe.worldctl") as native,
              patch("multihost_tls_checkpoint_probe.retained_entity", return_value=retained) as keep,
              patch("multihost_tls_checkpoint_probe.seed", return_value={"entity": 10}) as spawn):
            self.assertEqual(probe.resume(config, None, BOOTS, 9, 1),
                             {"entity": 10, "requested_floor": 9, "retained": retained})
        native.assert_not_called()
        keep.assert_called_once_with(config, 1)
        spawn.assert_called_once_with(config, "resumed", None, BOOTS)
        with (patch("multihost_tls_checkpoint_probe.seed", return_value={"entity": 9}),
              self.assertRaisesRegex(probe.ProbeError, "reused an entity ID")):
            probe.resume(config, None, BOOTS, 9)

    def test_rejects_retired_client_and_ca_for_distinct_handshake_causes(self):
        addresses = {endpoint: f"172.26.1.{i + 10}" for i, endpoint in enumerate(probe.STORES)}
        alert = ssl.SSLError("opaque wire message")
        alert.reason = "TLSV1_ALERT_UNKNOWN_CA"
        unknown = ssl.SSLCertVerificationError("opaque verification message")
        unknown.verify_code = 20
        with patch("multihost_tls_checkpoint_probe.connect_tls",
                   side_effect=["TLSv1.2", alert, unknown] * len(probe.STORES)) as do:
            result = probe.retired_credentials(addresses)
        self.assertEqual(set(result["endpoints"]), set(probe.STORES))
        for i, endpoint in enumerate(probe.STORES):
            current, retired_cert, retired_ca = do.call_args_list[3 * i:3 * i + 3]
            self.assertEqual(current.args, (endpoint, addresses[endpoint], probe.STORE_CA))
            self.assertEqual(retired_cert.args, current.args)
            self.assertNotEqual(retired_cert.kwargs["identity"], current.kwargs["identity"])
            self.assertEqual(retired_ca.args[-1], probe.RETIRED / "store-ca.pem")
            self.assertEqual(retired_ca.kwargs["identity"], current.kwargs["identity"])
            row = result["endpoints"][endpoint]
            self.assertTrue(all(row[key] for key in ("current_identity_authenticated", "retired_client_rejected", "retired_ca_rejected")))
        alert.reason = "SSLV3_ALERT_HANDSHAKE_FAILURE"
        with (patch("multihost_tls_checkpoint_probe.connect_tls", side_effect=["TLSv1.2", alert]),
              self.assertRaisesRegex(probe.ProbeError, "non-certificate TLS reason")):
            probe.retired_credentials(addresses)
        alert.reason = "TLSV1_ALERT_UNKNOWN_CA"
        unknown.verify_code = 64
        with (patch("multihost_tls_checkpoint_probe.connect_tls", side_effect=["TLSv1.2", alert, unknown]),
              self.assertRaisesRegex(probe.ProbeError, "other than unknown issuer")):
            probe.retired_credentials(addresses)


if __name__ == "__main__":
    unittest.main()
