import base64
from ipaddress import IPv4Network
import json
from pathlib import Path
import ssl
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.error import URLError

import container_host_loss as loss
from gateway_recovery_acceptance import operation_id
from multihost_tls_fixture import HOST_GROUP_GATEWAYS, stage
import multihost_tls_probe as probe
from multihost_tls_smoke import Bridge, gateway_fault
from remote_acceptance import AcceptanceHTTPStatus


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

    def test_continuing_session_can_only_use_a_surviving_gateway(self):
        roles = {name: SimpleNamespace(container_config="/etc/dwe/gateway")
                 for name in ("west", "spare-west", "gateway-a")}
        with self.assertRaisesRegex(ValueError, "surviving Gateway"):
            gateway_fault(None, roles, None, None, None, group=("west", "gateway-a"), gateway_name="gateway-a")

    def test_grouped_fault_exercises_lost_ingress_and_each_surviving_ingress(self):
        for group, members in loss.roles_by_group(True).items():
            with self.subTest(group=group), TemporaryDirectory() as folder:
                path = Path(folder)
                self.simulate_grouped_fault(path, group, members)

    def simulate_grouped_fault(self, path, group, members):
        failed, primary, _, lost = members
        surviving = tuple(name for name in HOST_GROUP_GATEWAYS.values() if name != lost)
        bridge = Mock(tag="dwe-ingress-test")
        bridge.create_network.return_value = IPv4Network("192.0.2.0/24")
        bridge.start_audit.return_value = ("audit.dwe.example", "192.0.2.40")
        bridge.audit_command.side_effect = lambda *args: args
        addresses = [f"https://{name}.dwe.example:2379" for name in loss.STORES]
        original = dict(zip(addresses, map(str, range(1, 4)), strict=True))
        failed_url = f"https://{failed}.dwe.example:2379"
        voters = {url: member for url, member in original.items() if url != failed_url}
        old = {"cluster_id": "31", "leader_id": original[failed_url], "member_ids": original,
               "leader_endpoint": failed_url}
        after = {"cluster_id": "31", "leader_id": next(iter(voters.values())), "member_ids": voters,
                 "linearizable_health": list(voters)}

        def session(name, entity, joined):
            return {"endpoint": probe.origin(name), "cell": primary, "entity": entity, "joined_monotonic_ns": joined,
                    "input_ack_monotonic_ns": joined + 1}

        lost_session = session(lost, 1, 10)
        offline = {"endpoint": lost_session["endpoint"], "outcome": "transport_unavailable", "start_ns": 21, "end_ns": 22}
        bridge.probe.side_effect = [old, lost_session, old, after, offline,
                                    session(surviving[0], 3, 23), session(surviving[1], 4, 25)]
        receipts = {address: {"receipts": [{"id": "proof"}]} for address in addresses}
        writes = {url: {"confirmed_revision": 53} for url in voters}
        stopped = [{"role": name} for name in members]

        def recover(*_, source_name, successor_name, group, observe, gateway_name):
            self.assertEqual((source_name, successor_name), (primary, f"spare-{primary}"))
            self.assertEqual(gateway_name, surviving[0])
            self.assertEqual(group, members)
            observe("armed", {"player": 2})
            observe("permitted", {"permit_monotonic_ns": 20})
            observe("killed", {"group": stopped})
            return {"fault": {"group": stopped}}

        result = {}
        with (patch("multihost_tls_fixture._stage_tls"), patch.object(loss, "run", side_effect=("3.7.1", "{}")),
              patch.object(loss, "gateway_fault", side_effect=recover), patch.object(loss, "check_containers", return_value={}),
              patch.object(loss, "confirm_writes", return_value=writes),
              patch.object(loss, "audit_gateway_receipts", return_value=receipts) as audit):
            loss.exercise(bridge, path / "fixtures", path, group, result, gateway_per_group=True)
        probes = [call.args for call in bridge.probe.call_args_list if call.args[0].startswith("gateway-")]
        input_call = lambda gateway: ("gateway-input", "--gateway", gateway, "--cell", primary)
        self.assertEqual(probes, [input_call(lost), ("gateway-offline", "--gateway", lost),
                                  *(input_call(name) for name in surviving)])
        self.assertEqual([call.args[4] for call in audit.call_args_list],
                         [primary, primary, f"spare-{primary}", f"spare-{primary}"])
        self.assertEqual([call.kwargs.get("after_revision") for call in audit.call_args_list], [None, None, 53, 53])
        self.assertEqual(set(result["ingress"]["new_sessions"]), set(surviving))
        self.assertEqual(result["ingress"]["continuing_session_entity"], 2)

    def test_gateway_receipt_audit_binds_exact_keys_to_each_independent_voter(self):
        bridge = Mock()
        bridge.audit_command.side_effect = lambda *argv: argv
        scope = {"world": "test", "space": "overworld"}
        quorum = {"cluster_id": "31", "member_ids": {"https://etcd-a:2379": "1", "https://etcd-b:2379": "2"}}
        session = {"scope": scope, "entity": 4, "input_ids": ["walk", "hold"]}
        receipts = [{"entity": 4, "id": operation_id(4, key), "found": True, "digest": "1" * 64,
                     "owner": "spare-west", "epoch": 2, "version": i, "view_version": 1,
                     "outcome": "applied", "revision": 41 + i} for i, key in enumerate(session["input_ids"], start=1)]
        proof = {**scope, "cluster_id": "31", "snapshot_revision": 45, "receipts": receipts}
        responses = {endpoint: {**proof, "member_id": member} for endpoint, member in quorum["member_ids"].items()}
        first, second = responses.values()
        with patch.object(loss, "run", side_effect=map(json.dumps, responses.values())) as run:
            capture = loss.audit_gateway_receipts(bridge, scope, quorum, session, "spare-west", after_revision=41)
        self.assertEqual(capture, responses)
        commands = [call.args for call in run.call_args_list]
        self.assertEqual([cmd[cmd.index("-store") + 1] for cmd in commands], list(quorum["member_ids"]))
        expected = tuple(item for row in receipts for item in ("-receipt", f"4:{row['id']}"))
        self.assertTrue(all(cmd[-4:] == expected for cmd in commands))
        with patch.object(loss, "run", return_value=json.dumps(proof)), \
                self.assertRaisesRegex(ValueError, "different original voter"):
            loss.audit_gateway_receipts(bridge, scope, quorum, session, "spare-west")
        with patch.object(loss, "run", side_effect=map(json.dumps, (first, first))), \
                self.assertRaisesRegex(ValueError, "different original voter"):
            loss.audit_gateway_receipts(bridge, scope, quorum, session, "spare-west")
        with patch.object(loss, "run", return_value=json.dumps(first)), self.assertRaisesRegex(ValueError, "ordered applied"):
            loss.audit_gateway_receipts(bridge, scope, quorum, session, "spare-west", after_revision=42)
        with patch.object(loss, "run", return_value=json.dumps({**first, "cluster_id": "32"})), \
                self.assertRaisesRegex(ValueError, "different scope, cluster or selection"):
            loss.audit_gateway_receipts(bridge, scope, quorum, session, "spare-west")
        altered = {**second, "receipts": [{**receipts[0], "digest": "2" * 64}, receipts[1]]}
        with patch.object(loss, "run", side_effect=map(json.dumps, (first, altered))), \
                self.assertRaisesRegex(ValueError, "different Gateway receipts"):
            loss.audit_gateway_receipts(bridge, scope, quorum, session, "spare-west")

    def test_stopped_gateway_requires_transport_loss(self):
        with patch.object(probe, "request", side_effect=URLError(ConnectionRefusedError())):
            self.assertEqual(probe.gateway_offline("gateway-a")["outcome"], "transport_unavailable")
        with patch.object(probe, "request", side_effect=AcceptanceHTTPStatus(probe.origin("gateway-a"), "/healthz", 503)), \
                self.assertRaisesRegex(ValueError, "still accepted a transport connection"):
            probe.gateway_offline("gateway-a")
        with patch.object(probe, "request", side_effect=URLError(ssl.SSLCertVerificationError())), self.assertRaises(URLError):
            probe.gateway_offline("gateway-a")

    def test_gateway_writes_use_the_session_token_without_exposing_it_in_evidence(self):
        scope = {"world": "test", "space": "overworld"}
        bounds = {"Min": {"X": -5, "Y": -2}, "Max": {"X": 5, "Y": 2}}
        cells = [{"cell": members[1], "bounds": bounds} for members in loss.HOST_FAULT_GROUPS.values()]
        mesh = {**scope, "assignments": cells}
        token, session = "fixture-join-token", "s" * 43
        with (patch.object(probe, "read_private", side_effect=(json.dumps(mesh).encode(), token.encode())),
              patch.object(probe, "verify_gateway_scope", return_value=scope) as scope_probe,
              patch.object(probe, "request", return_value=json.dumps({"entity": 4, "token": session})) as join,
              patch.object(probe, "Client") as client):
            proof = probe.gateway_input("gateway-b", "middle")
        endpoint = probe.origin("gateway-b")
        self.assertEqual(scope_probe.call_args.args[:3], (endpoint, token, mesh))
        self.assertEqual(join.call_args.args[:3], (endpoint, "/v1/join", token))
        self.assertEqual(join.call_args.args[3]["position"], {"X": 0, "Y": 0})
        client.assert_called_once_with(endpoint, session, 4)
        self.assertEqual([call.args for call in client.return_value.input.call_args_list],
                         [(proof["input_ids"][0], {"X": 1, "Y": 0}, 4), (proof["input_ids"][1], probe.ZERO, 4)])
        self.assertNotIn(session, json.dumps(proof))
        self.assertNotIn(token, json.dumps(proof))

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
