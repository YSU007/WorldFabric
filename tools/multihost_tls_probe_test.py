import argparse
from copy import deepcopy
import ipaddress
import json
import os
import ssl
import subprocess
import time
import unittest
from unittest.mock import patch

import multihost_tls_probe as probe


def quorum_fixture(endpoints):
    members = {endpoint: 18446744073709551599 + i for i, endpoint in enumerate(endpoints)}
    leader = members[endpoints[-1]]
    statuses = [
        {"Endpoint": endpoint, "Status": {"header": {"cluster_id": 99, "member_id": member},
                                          "leader": leader, "isLearner": False}}
        for endpoint, member in members.items()
    ]
    health = [{"endpoint": endpoint, "health": True, "took": "176µs"} for endpoint in endpoints]
    addresses = {endpoint: f"172.26.1.{10 + i}" for i, endpoint in enumerate(endpoints)}
    return statuses, health, addresses


class MultihostTLSProbeTests(unittest.TestCase):
    def test_quorum_names_an_existing_member_and_preserves_uint64_ids(self):
        for endpoints in (probe.STORES, probe.STORES[1:]):
            status, health, addresses = quorum_fixture(endpoints)
            got = probe.quorum_result(endpoints, list(reversed(status)), list(reversed(health)), addresses)
            self.assertEqual(got["leader_endpoint"], endpoints[-1])
            self.assertEqual(got["leader_id"], str(status[-1]["Status"]["header"]["member_id"]))
            self.assertEqual(got["cluster_id"], "99")
            self.assertEqual(got["endpoints"], list(endpoints))
            self.assertEqual(got["linearizable_health"], list(endpoints))
            self.assertEqual(set(got["member_ids"]), set(endpoints))

    def test_quorum_rejects_inconsistent_endpoint_health_status_and_identity(self):
        endpoints = probe.STORES[:2]
        cases = (
            ("duplicate member", lambda s, h: s[1]["Status"]["header"].update(member_id=s[0]["Status"]["header"]["member_id"])),
            ("cluster IDs", lambda s, h: s[1]["Status"]["header"].update(cluster_id=100)),
            ("leader mismatch", lambda s, h: s[1]["Status"].update(leader=1)),
            ("missing leader", lambda s, h: [row["Status"].update(leader=1) for row in s]),
            ("duplicate endpoint", lambda s, h: s[1].update(Endpoint=s[0]["Endpoint"])),
            ("wrong health endpoint", lambda s, h: h[1].update(endpoint=probe.STORES[2])),
            ("not healthy", lambda s, h: h[1].update(health=False)),
            ("truthy health", lambda s, h: h[1].update(health=1)),
            ("unhealthy despite flag", lambda s, h: h[1].update(error="error")),
            ("learner", lambda s, h: s[1]["Status"].update(isLearner=True)),
        )
        for label, update in cases:
            status, health, addresses = quorum_fixture(endpoints)
            update(status, health)
            with self.subTest(label=label), self.assertRaises(probe.ProbeError):
                probe.quorum_result(endpoints, status, health, addresses)

    def test_known_origins_and_distinct_private_addresses_are_required(self):
        self.assertEqual(probe.parse_stores(",".join(probe.STORES)), probe.STORES)
        self.assertEqual(probe.parse_stores(",".join(probe.STORES[:2])), probe.STORES[:2])
        for origins in (
            probe.STORES[0], ",".join([probe.STORES[0]] * 2),
            probe.STORES[0] + ",https://other.example:2379",
        ):
            with self.subTest(origins=origins), self.assertRaises(argparse.ArgumentTypeError):
                probe.parse_stores(origins)
        for result in (
            [{ipaddress.ip_address("172.26.0.2")}, {ipaddress.ip_address("172.26.0.2")}],
            [{ipaddress.ip_address("172.26.0.2")}, {ipaddress.ip_address("8.8.8.8")}],
            [{ipaddress.ip_address("172.26.0.2")}, {ipaddress.ip_address("fd00::1")}],
        ):
            with (self.subTest(result=result), patch("multihost_tls_probe.endpoint_ips", side_effect=result),
                  self.assertRaisesRegex(probe.ProbeError, "distinct private bridge")):
                probe.resolved(probe.STORES[:2])

    def test_quorum_gets_health_and_status_with_only_the_audit_client_identity(self):
        endpoints = probe.STORES[:2]
        responses = {}
        responses["status"], responses["health"], addresses = quorum_fixture(endpoints)
        seen = []

        def native(command, env, capture_output, timeout):
            self.assertEqual(command[:6], [
                "/fixture/bin/etcdctl", "--endpoints=" + ",".join(endpoints), "--cacert=/audit/store-ca.pem",
                "--cert=/audit/store-client.pem", "--key=/audit/store-client.key", "--write-out=json",
            ])
            self.assertTrue(capture_output)
            self.assertLessEqual(timeout, 5)
            self.assertNotIn("HTTPS_PROXY", env)
            self.assertEqual(command[-2], "endpoint")
            seen.append(command[-1])
            return subprocess.CompletedProcess(command, 0, json.dumps(responses[command[-1]]).encode(), b"")

        with (patch("multihost_tls_probe.subprocess.run", side_effect=native),
              patch("multihost_tls_probe.resolved", return_value=addresses),
              patch.dict(os.environ, {"HTTPS_PROXY": "http://127.0.0.1:1"})):
            got = probe.quorum(endpoints)
        self.assertEqual(seen, ["health", "status"])
        self.assertEqual(got["leader_endpoint"], endpoints[-1])

    def test_tls_negatives_check_the_cause_and_fail_if_handshake_succeeds(self):
        ip = "172.26.0.3"
        store = probe.STORES[0]
        missing = ssl.SSLError("invalid")
        missing.reason = "SSLV3_ALERT_BAD_CERTIFICATE"
        with patch("multihost_tls_probe.connect_tls", side_effect=missing) as call:
            self.assertEqual(probe.require_client_cert(store, ip, probe.STORE_CA), missing.reason)
        call.assert_called_once_with(store, ip, probe.STORE_CA, tls12=True)
        invalid = ssl.SSLError("credentials in untrusted error")
        invalid.reason = "TLSV1_ALERT_PROTOCOL_VERSION"
        with (patch("multihost_tls_probe.connect_tls", side_effect=invalid),
              self.assertRaisesRegex(probe.ProbeError, "different reason")):
            probe.require_client_cert(store, ip, probe.STORE_CA)
        with (patch("multihost_tls_probe.connect_tls", return_value="TLSv1.2"),
              self.assertRaisesRegex(probe.ProbeError, "accepted TLS without a client certificate")):
            probe.require_client_cert(store, ip, probe.STORE_CA)
        hostname = ssl.SSLCertVerificationError("wrong host")
        hostname.verify_code = 64
        worker = probe.origin("west")
        with patch("multihost_tls_probe.connect_tls", side_effect=hostname) as call:
            self.assertTrue(probe.require_dns_san(worker, ip))
        call.assert_called_once_with(worker, ip, probe.HTTP_CA, server_name=ip)
        hostname.verify_code = 20
        with (patch("multihost_tls_probe.connect_tls", side_effect=hostname),
              self.assertRaisesRegex(probe.ProbeError, "other than SAN")):
            probe.require_dns_san(worker, ip)

    def test_preflight_requires_standby_membership_and_live_operations_identity(self):
        workers = [probe.Worker(node, cell, probe.origin(node), probe.origin(node, 9443), "")
                   for node, cell in probe.CELLS.items()]
        assignments = [{"cell": worker.cell, "node": worker.node, "bounds": {}} for worker in workers[:2]]
        mesh = {"world": "fixture", "space": "map", "bounds": {}, "assignments": assignments, "secret": "secret"}
        scope = {"world": mesh["world"], "space": mesh["space"]}
        discovery = {"topology": {"version": 1, "bounds": {}, "assignments": assignments},
                     "members": [{"node": worker.node, "cell": worker.cell, "endpoint": worker.endpoint,
                                  "incarnation": f"boot-{worker.node}"} for worker in workers]}

        def http(endpoint, path, token=None, payload=None, **_):
            if path == "/internal/v3/discover":
                return json.dumps(discovery).encode()
            if path == "/metrics":
                worker = next((worker for worker in workers if worker.ops == endpoint), None)
                if worker is None:
                    self.assertEqual(endpoint, probe.origin("gateway", 9443))
                    return b"dwe_gateway_sessions 0\n"
                return (f'dwe_world_worker_info{{world="fixture",space="map",node="{worker.node}",'
                        f'cell="{worker.cell}",incarnation="boot-{worker.node}"}} 1\n').encode()
            self.assertIn(path, ("/readyz", "/healthz"))
            return b"{}"

        with (patch("multihost_tls_probe.request", side_effect=http),
              patch("multihost_tls_probe.verify_gateway_scope", return_value=scope)):
            checked = probe.preflight(mesh, workers, "join", time.monotonic() + 1)
            self.assertEqual(checked["gateway_scope"], scope)
            self.assertEqual(set(checked["mesh"]["members"]), {"west", "east", "spare-west"})
            initial = deepcopy(discovery["members"])
            discovery["members"].pop()
            with self.assertRaisesRegex(probe.ProbeError, "standby aliases"):
                probe.preflight(mesh, workers, "join", time.monotonic() + 1)
            discovery["members"] = initial
            discovery["members"][2]["incarnation"] = "other"
            with self.assertRaisesRegex(ValueError, "metrics identity"):
                probe.preflight(mesh, workers, "join", time.monotonic() + 1)


if __name__ == "__main__":
    unittest.main()
