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

    def test_direct_layout_uses_only_host_addresses(self):
        for host, address in self.addresses.items():
            compose = self.read_json(host, "compose.json")
            self.assertNotIn("networks", compose)
            for definition in compose["services"].values():
                self.assertNotIn("networks", definition)
                self.assertEqual({port["host_ip"] for port in definition["ports"]}, {address})

    def test_relay_layout_keeps_advertised_identity(self):
        addresses = {"mac": self.addresses["mac"], "windows": "172.28.30.10"}
        guest = "172.29.40.7"
        overlay = "dwe-test-relay-net"
        windows_origin = "https://172.28.30.10"
        for placement in ("coupled", "compact"):
            with self.subTest(placement=placement):
                output = self.output.parent / f"relay-{placement}"
                prepare(output, addresses, "dwe-mesh:fixture", placement,
                        mac_docker_network=overlay, windows_bind_ip=guest)
                mac = json.loads((output / "mac/compose.json").read_text())
                self.assertEqual(mac["networks"], {
                    "default": {},
                    "windows-relay": {"external": True, "name": overlay},
                })
                for definition in mac["services"].values():
                    self.assertEqual(definition["networks"], ["default", "windows-relay"])
                    self.assertEqual({port["host_ip"] for port in definition["ports"]}, {addresses["mac"]})
                windows = json.loads((output / "windows/compose.json").read_text())
                self.assertNotIn("networks", windows)
                for role, ports in {"etcd-c": {12379, 12380}, "east": {18443, 19443}}.items():
                    definition = windows["services"][role]
                    expected = {(ip, port, str(port)) for ip in (guest, addresses["windows"]) for port in ports}
                    actual = {(port["host_ip"], port["target"], port["published"]) for port in definition["ports"]}
                    self.assertEqual(actual, expected)
                    self.assertEqual(len(definition["ports"]), len(expected))
                for definition in windows["services"].values():
                    self.assertEqual(definition["extra_hosts"], {"etcd-a": addresses["mac"], "etcd-b": addresses["mac"]})
                voter = windows["services"]["etcd-c"]["environment"]
                self.assertEqual(voter["ETCD_INITIAL_CLUSTER"],
                                 "etcd-a=https://etcd-a:12380,etcd-b=https://etcd-b:12480,"
                                 "etcd-c=https://172.28.30.10:12380")
                self.assertEqual(voter["ETCD_ADVERTISE_CLIENT_URLS"], windows_origin + ":12379")
                self.assertEqual(voter["ETCD_INITIAL_ADVERTISE_PEER_URLS"], windows_origin + ":12380")
                self.assertNotIn(guest, voter["ETCD_INITIAL_CLUSTER"])

                endpoints = json.loads((output / "audit/endpoints.json").read_text())
                self.assertEqual(endpoints["workers"]["east"]["endpoint"], windows_origin + ":18443")
                self.assertEqual(endpoints["workers"]["east"]["ops"], windows_origin + ":19443")
                self.assertEqual(endpoints["stores"][-1], windows_origin + ":12379")
                layout = json.loads((output / "audit/mesh.json").read_text())
                self.assertEqual(bool(layout.get("sticky_motion_pages")), placement == "compact")
                self.assertEqual(layout["member_lease_ttl"], 9_000_000_000)
                for name in ("west", "spare-east"):
                    command = mac["services"][name]["command"]
                    self.assertEqual(command[command.index("-store") + 1], "https://etcd-a:12379,https://etcd-b:12479")
                command = windows["services"]["east"]["command"]
                self.assertEqual(command[command.index("-store") + 1], ",".join(endpoints["stores"]))
                for role in ("etcd-a", "etcd-b"):
                    tls = output / "mac" / role / "tls"
                    self.openssl("verify", "-verify_hostname", role, "-CAfile", tls / "peer-ca.crt", tls / "peer.crt")
                    self.openssl("verify", "-verify_hostname", role, "-CAfile", tls / "client-ca.crt",
                                 tls / "client-listener.crt")

                command = mac["services"]["gateway"]["command"]
                self.assertEqual(command[command.index("-worlds") + 1],
                                 "https://west:18443,https://172.28.30.10:18443")
                east_cert = output / "windows/east/tls/server.crt"
                http_ca = output / "audit/http-ca.pem"
                west_cert = output / "mac/west/tls/server.crt"
                self.openssl("verify", "-verify_hostname", "west", "-CAfile", http_ca, west_cert)
                self.openssl("verify", "-verify_ip", addresses["mac"], "-CAfile", http_ca, west_cert)
                self.openssl("verify", "-verify_hostname", "gateway", "-CAfile", http_ca,
                             output / "mac/gateway/tls/server.crt")
                self.openssl("verify", "-verify_ip", addresses["windows"], "-CAfile", http_ca, east_cert)
                other = subprocess.run(["openssl", "verify", "-verify_ip", guest, "-CAfile", http_ca, east_cert],
                                       capture_output=True, text=True, timeout=15)
                self.assertNotEqual(other.returncode, 0)
                self.assertIn("IP address mismatch", other.stderr)

    def test_tuned_coupled_uses_geometry_following_writes(self):
        settings = ("scoped_work_index", "revisioned_work_index", "fused_work_tick_read",
                    "revision_hinted_work_tick_read", "durable_handoff_batch", "durable_target_commit",
                    "durable_motion_ack_velocity")
        output = self.output.parent / "tuned"
        prepare(output, self.addresses, "dwe-mesh:fixture", "coupled", tune_coupled=True)
        mesh = json.loads((output / "audit/mesh.json").read_text())
        self.assertTrue(all(mesh.get(field) is True for field in settings))
        self.assertFalse(mesh.get("durable_sticky_ownership", False))
        self.assertEqual(json.loads((output / "windows/east/mesh.json").read_text()), mesh)
        self.assertEqual(json.loads((output / "mac/west/mesh.json").read_text()), mesh)
        with self.assertRaisesRegex(ValueError, "requires --placement coupled"):
            prepare(self.output.parent / "invalid-tuned", self.addresses, "dwe-mesh:fixture", "compact", tune_coupled=True)

    def test_relay_rejects_partial_or_conflicting_configuration(self):
        output = self.output.parent / "invalid"
        for settings in (
            {"mac_docker_network": "test"},
            {"windows_bind_ip": "172.29.40.7"},
            {"mac_docker_network": "host", "windows_bind_ip": "172.29.40.7"},
            {"mac_docker_network": "${EXPANSION}", "windows_bind_ip": "172.29.40.7"},
            {"mac_docker_network": "test", "windows_bind_ip": self.addresses["windows"]},
            {"mac_docker_network": "test", "windows_bind_ip": self.addresses["mac"]},
        ):
            with self.subTest(settings=settings):
                with self.assertRaises(ValueError):
                    prepare(output, self.addresses, "dwe-mesh:fixture", "compact", **settings)
                self.assertFalse(output.exists())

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
