from ipaddress import IPv4Network
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
from tempfile import TemporaryDirectory
import unittest

from multihost_tls_fixture import HOST_FAULT_GROUPS, HOST_GROUP_GATEWAYS, stage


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

    def test_loaded_world_keeps_the_fixed_split_and_uses_mmo_tuning(self):
        source = Path(__file__).resolve().parents[1]
        subnet = IPv4Network("172.29.194.0/24")
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            default, _ = stage(source, root / "default", subnet, "dwe-default")
            base_config = json.loads((source / "deployments/ha/multi-host/examples/mesh.base.json").read_text())
            self.assertEqual({key: value for key, value in default.items() if key not in ("world", "secret", "client_token")},
                             {key: value for key, value in base_config.items() if key != "world"})

            loaded, roles = stage(source, root / "loaded", subnet, "dwe-loaded", load_world_size=4096)
            self.assertEqual(loaded["bounds"], {
                "Min": {"X": -2048, "Y": -2048}, "Max": {"X": 2048, "Y": 2048},
            })
            self.assertEqual(loaded["assignments"], [
                {"cell": "west", "node": "west", "bounds": {
                    "Min": {"X": -2048, "Y": -2048}, "Max": {"X": 0, "Y": 2048},
                }},
                {"cell": "east", "node": "east", "bounds": {
                    "Min": {"X": 0, "Y": -2048}, "Max": {"X": 2048, "Y": 2048},
                }},
            ])
            for field in ("standby", "member_lease_ttl", "simulation_mode", "tick_interval", "event_limit"):
                self.assertEqual(loaded[field], default[field])
            self.assertFalse(loaded.get("durable_sticky_ownership", False))
            tuning = {
                "chunk_size": 16, "index_size": 16, "history_limit": 256, "cache_limit": 512,
                "cache_max_age": 150_000_000, "scoped_work_index": True, "revisioned_work_index": True,
                "fused_work_tick_read": True, "revision_hinted_work_tick_read": True, "durable_tick_parallelism": 8,
                "durable_handoff_batch": True, "durable_target_commit": True, "durable_motion_batch_size": 94,
            }
            self.assertEqual({key: loaded[key] for key in tuning}, tuning)
            for config in (root / "loaded" / "audit", *(role.config_dir for role in roles
                                                          if role.container_config != "/etc/dwe/etcd")):
                self.assertEqual(json.loads((config / "mesh.json").read_text()), loaded)
            with self.assertRaisesRegex(ValueError, "load world size"):
                stage(source, root / "invalid", subnet, "dwe-invalid", load_world_size=0)
            self.assertFalse((root / "invalid").exists())

    def test_gateway_per_group_has_its_own_tls_name_and_primary_ingress(self):
        source = Path(__file__).resolve().parents[1]
        subnet = IPv4Network("172.29.194.0/24")
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            with self.assertRaisesRegex(ValueError, "host-fault topology"):
                stage(source, root / "invalid", subnet, "dwe-invalid", gateway_per_group=True)
            self.assertFalse((root / "invalid").exists())

            _, roles = stage(source, root / "grouped", subnet, "dwe-grouped", host_fault_groups=True,
                             gateway_per_group=True)
            gateways = {role.name: role for role in roles if role.container_config == "/etc/dwe/gateway"}
            self.assertCountEqual(gateways, HOST_GROUP_GATEWAYS.values())
            self.assertEqual(len(roles), len({role.address for role in roles}))
            audit = root / "grouped/audit"
            expected = {f"https://{names[1]}.dwe.example:8443" for names in HOST_FAULT_GROUPS.values()}
            for offset, (group, name) in enumerate(HOST_GROUP_GATEWAYS.items(), start=31):
                role = gateways[name]
                self.assertEqual(role.address, str(subnet[offset]))
                self.assertEqual(role.argv[0], "/usr/local/bin/gatewayd")
                argv = dict(zip(role.argv[1::2], role.argv[2::2], strict=True))
                self.assertEqual(argv["-listen"], f"{role.address}:8443")
                self.assertEqual(argv["-ops-listen"], f"{role.address}:9443")
                actual = argv["-worlds"].split(",")
                self.assertCountEqual(actual, expected)
                self.assertEqual(actual[0], f"https://{HOST_FAULT_GROUPS[group][1]}.dwe.example:8443")
                self.assertEqual((role.config_dir / "join-token").read_bytes(), (audit / "join-token").read_bytes())
                leaf = role.config_dir / "tls/server.crt"
                self.verify(leaf, audit / "http-ca.pem", "-purpose", "sslserver", "-verify_hostname", role.alias)
                self.verify(leaf, audit / "http-ca.pem", "-purpose", "sslserver", "-verify_ip", role.address, valid=False)
                alternate = next(other.alias for other in gateways.values() if other.name != name)
                self.verify(leaf, audit / "http-ca.pem", "-purpose", "sslserver", "-verify_hostname", alternate, valid=False)

    def test_restored_world_uses_a_separate_network_and_trust(self):
        source = Path(__file__).resolve().parents[1]
        with TemporaryDirectory() as temporary:
            original = Path(temporary) / "original"
            restored = Path(temporary) / "restored"
            old_mesh, old_roles = stage(source, original, IPv4Network("172.29.194.0/24"), "dwe-source")
            new_mesh, new_roles = stage(
                source, restored, IPv4Network("172.29.195.0/24"), "dwe-restored", world=old_mesh["world"],
            )
            for field in ("world", "space", "bounds", "assignments", "standby"):
                self.assertEqual(old_mesh[field], new_mesh[field])
            for field in ("secret", "client_token"):
                self.assertNotEqual(old_mesh[field], new_mesh[field])
            for old, new in zip(old_roles, new_roles, strict=True):
                self.assertEqual(old.alias, new.alias)
                self.assertEqual(old.container_config, new.container_config)
                self.assertEqual(old.argv[0], new.argv[0])
                self.assertNotEqual(old.address, new.address)
                if old.container_config == "/etc/dwe/etcd":
                    self.assertIn("ETCD_INITIAL_CLUSTER_TOKEN=dwe-source\n", old.env_file.read_text())
                    self.assertIn("ETCD_INITIAL_CLUSTER_TOKEN=dwe-restored\n", new.env_file.read_text())
                    for leaf in ("client-listener.crt", "peer.crt"):
                        self.assertNotEqual((old.config_dir / "tls" / leaf).read_bytes(),
                                            (new.config_dir / "tls" / leaf).read_bytes())
                else:
                    self.assertEqual(json.loads((new.config_dir / "mesh.json").read_text()), new_mesh)

            old_audit, new_audit = original / "audit", restored / "audit"
            for file in ("store-ca.pem", "raft-ca.pem", "http-ca.pem", "store-client.key", "join-token"):
                self.assertNotEqual((old_audit / file).read_bytes(), (new_audit / file).read_bytes())
            self.verify(new_audit / "store-client.pem", new_audit / "store-ca.pem", "-purpose", "sslclient")
            self.verify(new_audit / "store-client.pem", old_audit / "store-ca.pem", "-purpose", "sslclient", valid=False)
            self.verify(old_audit / "store-client.pem", new_audit / "store-ca.pem", "-purpose", "sslclient", valid=False)
            self.verify(restored / "etcd-a/tls/peer.crt", old_audit / "raft-ca.pem", "-purpose", "sslserver", valid=False)
            for host in ("west", "gateway"):
                leaf = restored / host / "tls/server.crt"
                self.verify(leaf, new_audit / "http-ca.pem", "-purpose", "sslserver")
                self.verify(leaf, old_audit / "http-ca.pem", "-purpose", "sslserver", valid=False)

    def verify(self, leaf, ca, *options, valid=True):
        result = subprocess.run(
            ["openssl", "verify", "-x509_strict", "-CAfile", ca, *options, leaf],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=10,
        )
        self.assertEqual(result.returncode == 0, valid, result.stderr.decode(errors="replace"))


if __name__ == "__main__":
    unittest.main()
