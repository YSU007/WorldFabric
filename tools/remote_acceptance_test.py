import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from remote_acceptance import Worker, configured, main, scan_mesh, verify_addresses


HOST_ONE = "b97ab60e-cfa9-4f7a-a8ca-59edbded9813"
HOST_TWO = "54965805-3b9a-4259-831f-f96cbae1ba59"


def worker(node, api, ops, host):
    return {"node": node, "endpoint": api, "ops": ops, "physical_host_id": host}


class RemoteAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.mesh = Path(self.tmp.name) / "mesh.json"
        self.manifest = Path(self.tmp.name) / "manifest.json"
        self.mesh.write_text(json.dumps({
            "world": "test", "space": "test", "secret": "private-peer", "client_token": "private-client",
            "assignments": [{"node": "a", "cell": "west"}, {"node": "b", "cell": "east"}],
        }))
        self.mesh.chmod(0o600)

    def write_workers(self, second_host=HOST_TWO):
        self.manifest.write_text(json.dumps({
            "inventory_reference": "physical asset register",
            "workers": [
                worker("a", "https://a.invalid", "https://a.invalid:8443", HOST_ONE),
                worker("b", "https://b.invalid", "https://b.invalid:8443", second_host),
            ],
        }))

    def test_default_validation_uses_no_network(self):
        self.write_workers()
        args = ["remote_acceptance.py", "--manifest", str(self.manifest), "--mesh", str(self.mesh)]
        with (patch("sys.argv", args), patch("sys.stdout", new=io.StringIO()) as output,
              patch("remote_acceptance.socket.getaddrinfo", side_effect=AssertionError("unexpected DNS")),
              patch("remote_acceptance.OPENER.open", side_effect=AssertionError("unexpected HTTP"))):
            main()
        self.assertIn("offline", output.getvalue())

    def test_duplicate_hardware_id_normalized(self):
        self.write_workers(HOST_ONE.upper())
        with self.assertRaisesRegex(ValueError, "repeated physical host"):
            configured(self.mesh, self.manifest, local=False)
        _, _, workers = configured(self.mesh, self.manifest, local=True)
        self.assertEqual(workers[0].host_id, workers[1].host_id)

    def test_remote_rejects_loopback_and_same_ip_aliases(self):
        endpoints = [
            Worker("a", "west", "https://192.0.2.1", "https://192.0.2.1:8443", HOST_ONE),
            Worker("b", "east", "https://[::ffff:c000:201]", "https://192.0.2.1:8444", HOST_TWO),
        ]
        with self.assertRaisesRegex(ValueError, "share a resolved address"):
            verify_addresses(endpoints, local=False, allow_plaintext=False)
        endpoints[1] = Worker("b", "east", "https://127.0.0.2", "https://127.0.0.2:8444", HOST_TWO)
        with self.assertRaisesRegex(ValueError, "non-loopback"):
            verify_addresses(endpoints, local=False, allow_plaintext=False)

    def test_live_cell_mismatch_stops_preflight(self):
        endpoints = [
            Worker("a", "west", "http://127.0.0.1:9001", "http://127.0.0.1:9101", HOST_ONE),
            Worker("b", "east", "http://127.0.0.1:9002", "http://127.0.0.1:9102", HOST_TWO),
        ]
        mesh = {
            "secret": "private-peer",
            "assignments": [{"node": w.node, "cell": w.cell, "bounds": {}} for w in endpoints],
        }
        with patch("remote_acceptance.request", side_effect=[b"{}", b'{"Cell":"east"}']) as request:
            with self.assertRaisesRegex(ValueError, "wrong Cell"):
                scan_mesh(mesh, endpoints)
        self.assertEqual([call.args[1] for call in request.call_args_list], ["/readyz", "/internal/v3/load"])


if __name__ == "__main__":
    unittest.main()
