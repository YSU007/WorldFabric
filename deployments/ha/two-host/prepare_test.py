import json
from pathlib import Path
import stat
import subprocess
import tempfile
import unittest

from prepare import ETCD, prepare


class TwoHostBundleTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.output = Path(cls.temporary.name) / "bundle"
        cls.addresses = {"mac": "192.168.50.10", "windows": "192.168.50.20"}
        prepare(cls.output, cls.addresses, "dwe-mesh:fixture", "compact")

    def read_json(self, *parts):
        return json.loads(self.output.joinpath(*parts).read_text())

    def test_host_bindings_and_quorum_coordinates(self):
        mac = self.read_json("mac", "compose.json")["services"]
        windows = self.read_json("windows", "compose.json")["services"]
        self.assertEqual(set(mac), {"etcd-a", "etcd-b", "west", "spare-east", "gateway"})
        self.assertEqual(set(windows), {"etcd-c", "east"})
        voters = {name: services[name] for services in (mac, windows) for name in services if name.startswith("etcd-")}
        expected_cluster = ("etcd-a=https://192.168.50.10:12380,etcd-b=https://192.168.50.10:12480,"
                            "etcd-c=https://192.168.50.20:12380")
        expected_stores = ["https://192.168.50.10:12379", "https://192.168.50.10:12479", "https://192.168.50.20:12379"]
        self.assertEqual(self.read_json("audit", "endpoints.json")["stores"], expected_stores)
        for name, voter in voters.items():
            with self.subTest(name=name):
                env = voter["environment"]
                self.assertEqual(voter["image"], ETCD)
                self.assertEqual(env["ETCD_INITIAL_CLUSTER"], expected_cluster)
                self.assertEqual(env["ETCD_PEER_CERT_ALLOWED_CN"], "etcd-a,etcd-b,etcd-c")
                self.assertEqual(env["ETCD_PEER_CLIENT_CERT_AUTH"], "true")
                self.assertTrue(env["ETCD_PEER_CLIENT_CERT_FILE"].endswith("/peer-client.crt"))
                self.assertEqual(voter["volumes"][1]["source"], f"./{name}/data")
        for services in (mac, windows):
            ports = [p["published"] for service in services.values() for p in service["ports"]]
            self.assertEqual(len(set(ports)), len(ports))

    def test_certificates_bind_expected_origins(self):
        source = self.output / "windows" / "etcd-c" / "tls"
        audit = self.output / "audit"
        self.openssl("verify", "-purpose", "sslserver", "-verify_ip", self.addresses["windows"],
                     "-CAfile", source / "peer-ca.crt", source / "peer.crt")
        self.openssl("verify", "-purpose", "sslclient", "-CAfile", source / "peer-ca.crt", source / "peer-client.crt")
        self.openssl("verify", "-purpose", "sslserver", "-verify_ip", "127.0.0.1",
                     "-CAfile", audit / "store-ca.pem", source / "client-listener.crt")
        self.openssl("verify", "-purpose", "sslclient", "-CAfile", audit / "store-ca.pem", source / "gateway-client.crt")
        self.openssl("verify", "-purpose", "sslserver", "-verify_ip", self.addresses["windows"],
                     "-CAfile", audit / "http-ca.pem", self.output / "windows" / "east" / "tls" / "server.crt")
        self.openssl("verify", "-purpose", "sslserver", "-verify_ip", self.addresses["mac"],
                     "-CAfile", audit / "http-ca.pem", self.output / "mac" / "gateway" / "tls" / "server.crt")

    def test_mesh_and_credentials_remain_role_scoped(self):
        audit_mesh = self.read_json("audit", "mesh.json")
        self.assertEqual(self.read_json("windows", "east", "mesh.json"), audit_mesh)
        self.assertEqual(self.read_json("mac", "spare-east", "mesh.json"), audit_mesh)
        self.assertEqual(audit_mesh["standby"], [{"cell": "east", "node": "spare-east"}])
        self.assertTrue(audit_mesh["sticky_motion_pages"])
        self.assertTrue(audit_mesh["sticky_motion_marker_delta"])
        self.assertEqual(stat.S_IMODE((self.output / "audit" / "store-client.key").stat().st_mode), 0o600)
        self.assertFalse((self.output / "windows" / "east" / "join-token").exists())
        self.assertFalse(any(self.output.glob(".issuer-*")))

    def openssl(self, *args):
        result = subprocess.run(["openssl", *args], capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
