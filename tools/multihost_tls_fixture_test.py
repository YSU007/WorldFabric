from ipaddress import IPv4Network
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
from tempfile import TemporaryDirectory
import unittest

from multihost_tls_fixture import stage


@unittest.skipUnless(shutil.which("openssl"), "requires openssl")
class MultihostTLSFixtureTest(unittest.TestCase):
    def test_deployment_arguments_and_tls_identities(self):
        source = Path(__file__).resolve().parents[1]
        subnet = IPv4Network("172.29.194.0/24")
        tag = "dwe-smoke-test"
        with TemporaryDirectory() as temporary:
            scratch = Path(temporary) / "fixture"
            mesh, roles = stage(source, scratch, subnet, tag)
            self.assertEqual(mesh["world"], tag)
            self.assertEqual(mesh["space"], "overworld")
            self.assertEqual([role.name for role in roles],
                             ["etcd-a", "etcd-b", "etcd-c", "west", "east", "spare-west", "gateway"])
            self.assertEqual([role.address for role in roles], [str(subnet[i]) for i in (11, 12, 13, 21, 22, 23, 31)])
            audit = scratch / "audit"
            self.assertEqual(set(path.name for path in audit.iterdir()), {
                "mesh.json", "join-token", "http-ca.pem", "store-ca.pem", "raft-ca.pem", "store-client.pem", "store-client.key",
            })
            self.assertEqual(json.loads((audit / "mesh.json").read_text()), mesh)
            self.assertFalse(any(scratch.glob(".issuer-*")))
            self.assertEqual(len({mesh["secret"], mesh["client_token"], (audit / "join-token").read_text().strip()}), 3)
            self.verify(audit / "store-client.pem", audit / "store-ca.pem", "-purpose", "sslclient")
            self.verify(audit / "store-client.pem", audit / "raft-ca.pem", "-purpose", "sslclient", valid=False)

            for role in roles:
                self.assertEqual(role.alias, f"{role.name}.dwe.example")
                tls = role.config_dir / "tls"
                env = dict(line.split("=", 1) for line in role.env_file.read_text().splitlines())
                if role.name.startswith("etcd-"):
                    self.assertEqual(role.argv, ("/usr/local/bin/etcd",))
                    self.assertEqual(role.container_config, "/etc/dwe/etcd")
                    self.assertEqual(env["ETCD_INITIAL_CLUSTER_TOKEN"], tag)
                    self.assertEqual(env["ETCD_LISTEN_CLIENT_URLS"], f"https://{role.address}:2379")
                    self.assertEqual(env["ETCD_LISTEN_PEER_URLS"], f"https://{role.address}:2380")
                    for leaf, ca, wrong in (("client-listener.crt", "store", "raft"), ("peer.crt", "raft", "store")):
                        issuer = audit / f"{ca}-ca.pem"
                        self.verify(tls / leaf, issuer, "-purpose", "sslserver", "-verify_hostname", role.alias)
                        self.verify(tls / leaf, issuer, "-purpose", "sslserver", "-verify_ip", role.address)
                        self.verify(tls / leaf, issuer, "-purpose", "sslclient")
                        self.verify(tls / leaf, audit / f"{wrong}-ca.pem", valid=False)
                else:
                    flags = dict(zip(role.argv[1::2], role.argv[2::2], strict=True))
                    self.assertEqual(flags["-listen"], f"{role.address}:8443")
                    self.assertEqual(flags["-ops-listen"], f"{role.address}:9443")
                    self.assertEqual(json.loads((role.config_dir / "mesh.json").read_text()), mesh)
                    server = tls / "server.crt"
                    self.verify(server, audit / "http-ca.pem", "-purpose", "sslserver", "-verify_hostname", role.alias)
                    self.verify(server, audit / "http-ca.pem", "-verify_ip", role.address, valid=False)
                    if role.name == "gateway":
                        self.assertEqual(role.argv[0], "/usr/local/bin/gatewayd")
                        self.assertEqual(role.container_config, "/etc/dwe/gateway")
                        self.assertEqual(flags["-worlds"], "https://west.dwe.example:8443,https://east.dwe.example:8443")
                        self.assertEqual((role.config_dir / "join-token").read_bytes(), (audit / "join-token").read_bytes())
                        self.verify(server, tls / "mesh-ca.crt", valid=False)
                    else:
                        self.assertEqual(role.argv[0], "/usr/local/bin/worldd")
                        self.assertEqual(role.container_config, "/etc/dwe/worker")
                        self.assertEqual(flags["-node"], role.name)
                        self.assertEqual(flags["-advertise"], f"https://{role.alias}:8443")
                        self.verify(server, tls / "mesh-ca.crt", "-purpose", "sslserver")
                        self.verify(tls / "store-client.crt", audit / "store-ca.pem", "-purpose", "sslclient")
                        self.verify(tls / "store-client.crt", audit / "store-ca.pem", "-purpose", "sslserver", valid=False)

            for path in [scratch, *scratch.rglob("*")]:
                info = path.stat()
                self.assertEqual(stat.S_IMODE(info.st_mode), 0o700 if path.is_dir() else 0o600, path)
                self.assertEqual(info.st_uid, os.getuid(), path)

    def verify(self, leaf, ca, *options, valid=True):
        result = subprocess.run(
            ["openssl", "verify", "-x509_strict", "-CAfile", ca, *options, leaf],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=10,
        )
        self.assertEqual(result.returncode == 0, valid, result.stderr.decode(errors="replace"))


if __name__ == "__main__":
    unittest.main()
