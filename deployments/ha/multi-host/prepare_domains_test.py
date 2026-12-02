import json
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
import unittest

from prepare_domains import prepare


ADDRESSES = ("192.0.2.11", "192.0.2.12", "192.0.2.13")
SUFFIX = "dwe.example"
WORLD = "lab-three-domains"


def read_env(path):
    return dict(line.split("=", 1) for line in path.read_text().splitlines())


class PrepareDomainsTests(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.bundle = Path(root.name) / "test-bundle"

    def test_distributes_authority_seeds_and_tls_roles_across_three_domains(self):
        prepare(self.bundle, ADDRESSES, SUFFIX, WORLD)
        manifest = json.loads((self.bundle / "topology.json").read_text())
        domains = manifest["domains"]
        stores = {f"https://etcd-{key}.{SUFFIX}:2379" for key in "abc"}
        peers = {f"etcd-{key}=https://etcd-{key}.{SUFFIX}:2380" for key in "abc"}
        endpoints = {f"https://{node}.{SUFFIX}:8443" for node in ("west", "middle", "east")}
        self.assertEqual(set(domains), set("abc"))
        self.assertEqual(manifest["world"], WORLD)
        cluster_tokens, join_tokens, mesh_documents = set(), set(), set()
        worker_host = {}

        for domain, layout in domains.items():
            ip = ADDRESSES["abc".index(domain)]
            etc = self.bundle / domain / "etc/dwe"
            etcd = read_env(etc / "etcd/etcd.env")
            self.assertEqual(layout["ipv4"], ip)
            self.assertEqual(etcd["ETCD_NAME"], f"etcd-{domain}")
            self.assertEqual(etcd["ETCD_LISTEN_CLIENT_URLS"], f"https://{ip}:2379")
            self.assertEqual(etcd["ETCD_LISTEN_PEER_URLS"], f"https://{ip}:2380")
            self.assertEqual(etcd["ETCD_ADVERTISE_CLIENT_URLS"], layout["store"])
            self.assertEqual(etcd["ETCD_INITIAL_ADVERTISE_PEER_URLS"], layout["peer"])
            self.assertEqual(set(etcd["ETCD_INITIAL_CLUSTER"].split(",")), peers)
            cluster_tokens.add(etcd["ETCD_INITIAL_CLUSTER_TOKEN"])

            gateway = read_env(etc / "gateway/gateway.env")
            self.assertEqual(gateway["DWE_LISTEN"], f"{ip}:8445")
            self.assertEqual(gateway["DWE_OPS_LISTEN"], f"{ip}:9445")
            self.assertEqual(set(gateway["DWE_WORLD_ENDPOINTS"].split(",")), endpoints)
            self.assertEqual(layout["gateway"]["api"], f"https://gateway-{domain}.{SUFFIX}:8445")
            join_tokens.add((etc / "gateway/join-token").read_text())
            mesh_documents.add((etc / "gateway/mesh.json").read_text())
            self.assertTrue((etc / "etcd/tls").is_dir() and (etc / "gateway/tls").is_dir())

            self.assertEqual(len(layout["workers"]), 2)
            for node, addresses in layout["workers"].items():
                path = etc / "worker" / node
                env = read_env(path / "worker.env")
                port = 8444 if node.startswith("spare-") else 8443
                self.assertNotIn(node, worker_host)
                worker_host[node] = domain
                self.assertEqual((env["DWE_LISTEN"], env["DWE_OPS_LISTEN"]), (f"{ip}:{port}", f"{ip}:{port + 1000}"))
                self.assertEqual((env["DWE_NODE"], env["DWE_ADVERTISE"]), (node, addresses["api"]))
                self.assertEqual(set(env["DWE_STORE_ENDPOINTS"].split(",")), stores)
                self.assertTrue((path / "tls").is_dir())
                mesh_documents.add((path / "mesh.json").read_text())

        self.assertEqual(len(cluster_tokens), 1)
        self.assertNotIn("REPLACE_CLUSTER_TOKEN", cluster_tokens)
        self.assertEqual(len(join_tokens), 1)
        mesh, = mesh_documents
        topology = json.loads(mesh)
        self.assertEqual(topology["world"], WORLD)
        standby = {row["cell"]: row["node"] for row in topology["standby"]}
        primaries = {row["cell"]: row["node"] for row in topology["assignments"]}
        self.assertEqual(set(primaries), {"west", "middle", "east"})
        self.assertEqual(set(primaries.values()) | set(standby.values()), set(worker_host))
        for cell in primaries:
            self.assertNotEqual(worker_host[primaries[cell]], worker_host[standby[cell]])
        self.assertEqual(stat.S_IMODE(self.bundle.stat().st_mode), 0o700)
        for path in self.bundle.rglob("*"):
            if path.is_file():
                self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)

    def test_invalid_inventory_and_existing_destination_are_rejected(self):
        for addresses, suffix, world in (
            ((ADDRESSES[0], ADDRESSES[0], ADDRESSES[2]), SUFFIX, WORLD),
            (("127.0.0.1", *ADDRESSES[1:]), SUFFIX, WORLD),
            (ADDRESSES, "bad\n.env", WORLD),
            (ADDRESSES, SUFFIX, "../world"),
        ):
            with self.subTest(addresses=addresses, suffix=suffix, world=world), self.assertRaises(ValueError):
                prepare(self.bundle, addresses, suffix, world)
            self.assertFalse(self.bundle.exists())
        self.bundle.mkdir()
        sentinel = self.bundle / "sentinel"
        sentinel.write_text("existing")
        with self.assertRaises(FileExistsError):
            prepare(self.bundle, ADDRESSES, SUFFIX, WORLD)
        self.assertEqual(sentinel.read_text(), "existing")
