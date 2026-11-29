import base64
from ipaddress import IPv4Network
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import container_host_loss as loss
from multihost_tls_fixture import stage
from multihost_tls_smoke import Bridge


class HostGroupTests(unittest.TestCase):
    def test_every_voter_and_primary_has_a_group_and_an_external_standby(self):
        with TemporaryDirectory() as folder:
            with patch("multihost_tls_fixture._stage_tls"):
                mesh, roles = stage(loss.ROOT, Path(folder), IPv4Network("192.0.2.0/24"), "dwe-test",
                                    host_fault_groups=True)
            active = {row["node"]: row["cell"] for row in mesh["assignments"]}
            standby = {row["node"]: row["cell"] for row in mesh["standby"]}
            expected = {*loss.STORES, *active, *standby}
            grouped = []
            for members in loss.HOST_FAULT_GROUPS.values():
                voter, primary, spare = members
                self.assertIn(voter, loss.STORES)
                self.assertIn(primary, active)
                self.assertIn(spare, standby)
                self.assertNotEqual(active[primary], standby[spare])
                self.assertNotIn(f"spare-{primary}", members)
                grouped.extend(members)
            self.assertCountEqual(grouped, expected)
            self.assertEqual({role.name for role in roles} - set(grouped), {"gateway"})
            self.assertEqual(len({role.address for role in roles}), len(roles))
            self.assertTrue(mesh["sticky_motion_pages"])
            self.assertTrue(mesh["sticky_motion_marker_delta"])
            gateway, = [role for role in roles if role.name == "gateway"]
            args = dict(zip(gateway.argv[1::2], gateway.argv[2::2], strict=True))
            self.assertEqual(set(args["-worlds"].split(",")), {f"https://{name}.dwe.example:8443" for name in active})

    def test_kill_many_uses_one_fault_operation_and_confirms_every_exit(self):
        bridge = Bridge("example", "linux/amd64", Path("."))
        live = {"Running": True}
        stopped = {"Running": False, "OOMKilled": False, "ExitCode": 137}
        inspected = [("id-a", live, {}), ("id-b", live, {}), ("id-a", stopped, {}), ("id-b", stopped, {})]
        with patch.object(bridge, "inspect", side_effect=inspected), patch("multihost_tls_smoke.run") as docker:
            self.assertEqual(bridge.kill_many(("a", "b")), [
                {"role": "a", "container_id": "id-a", "exit_code": 137},
                {"role": "b", "container_id": "id-b", "exit_code": 137},
            ])
        self.assertEqual([call.args for call in docker.call_args_list],
                         [("docker", "kill", "--signal", "KILL", "id-a", "id-b"),
                          ("docker", "wait", "id-a", "id-b")])

    def test_majority_must_retain_original_voter_identities(self):
        before = {"cluster_id": "31", "member_ids": {"a": "1", "b": "2", "c": "3"}}
        after = {"cluster_id": "31", "member_ids": {"b": "2", "c": "3"},
                 "linearizable_health": ["b", "c"], "leader_id": "2"}
        loss.verify_majority(before, after, "a")
        for change in ({"cluster_id": "32"}, {"member_ids": {"b": "2", "c": "4"}},
                       {"leader_id": "1"}, {"linearizable_health": ["b"]}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                loss.verify_majority(before, {**after, **change}, "a")

    def test_exact_receipt_binds_voter_key_value_and_revision(self):
        encode = lambda text: base64.b64encode(text.encode()).decode()
        item = {"key": encode("key"), "value": encode("value"), "create_revision": 4,
                "mod_revision": 4, "version": 1}
        response = {"count": 1, "header": {"cluster_id": 9, "member_id": 2, "revision": 7}, "kvs": [item]}
        self.assertEqual(loss.exact_receipt(response, "key", "value", 4, "9", "2"),
                         {"revision": 4, "serving_member_id": "2"})
        with self.assertRaisesRegex(ValueError, "intended original voter"):
            loss.exact_receipt(response, "key", "value", 4, "9", "3")
        with self.assertRaisesRegex(ValueError, "acknowledged write"):
            loss.exact_receipt(response, "key", "value", 5, "9", "2")
        with self.assertRaisesRegex(ValueError, "acknowledged write"):
            loss.exact_receipt(response, "key", "old", 4, "9", "2")


if __name__ == "__main__":
    unittest.main()
