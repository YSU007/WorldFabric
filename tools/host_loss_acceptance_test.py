from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch

import host_loss_acceptance as acceptance


def layout():
    mesh = {"world": "lab", "space": "overworld", "assignments": [], "standby": []}
    topology = {"world": "lab", "space": "overworld", "domains": {}}
    resolved = {}
    for index, (group, source, standby) in enumerate(
        (("a", "west", "spare-east"), ("b", "middle", "spare-west"), ("c", "east", "spare-middle")), 11
    ):
        ip = f"192.0.2.{index}"
        primary = f"https://{source}.dwe.example:8443"
        spare = f"https://{standby}.dwe.example:8444"
        voter = f"https://etcd-{group}.dwe.example:2379"
        gateway = f"https://gateway-{group}.dwe.example:8445"
        resolved.update(dict.fromkeys((primary, spare, voter, gateway), [ip]))
        topology["domains"][group] = {"ipv4": ip, "store": voter, "gateway": {"api": gateway},
                                      "workers": {source: {"api": primary}, standby: {"api": spare}}}
        mesh["assignments"].append({"cell": source, "node": source})
        mesh["standby"].append({"cell": source, "node": f"spare-{source}"})
    return mesh, topology, resolved


class HostLossAcceptanceTests(unittest.TestCase):
    def test_plan_binds_each_fault_to_its_source_and_cross_domain_standby(self):
        mesh, topology, addresses = layout()
        with patch.object(acceptance, "resolve_stores", return_value=addresses) as resolve:
            for target, expected_source in (("a", "west"), ("b", "middle"), ("c", "east")):
                with self.subTest(target=target):
                    plan = acceptance.fault_plan("lab", mesh, topology, target)
                    self.assertEqual((plan.source, plan.successor), (expected_source, f"spare-{expected_source}"))
                    self.assertEqual(plan.failed_voter, topology["domains"][target]["store"])
                    self.assertEqual(plan.failed_gateway, topology["domains"][target]["gateway"]["api"])
                    self.assertEqual(plan.failed_workers, {
                        node: entry["api"] for node, entry in topology["domains"][target]["workers"].items()
                    })
                    self.assertEqual(plan.failed_address, topology["domains"][target]["ipv4"])
                    self.assertEqual(plan.unaffected_cells, {row["cell"]: row["node"] for row in mesh["assignments"]
                                                            if row["cell"] != expected_source})
                    self.assertEqual(set(plan.live_gateways), set(plan.gateway_addresses) - {plan.failed_gateway})
                    self.assertNotEqual(addresses[plan.source_endpoint], addresses[plan.successor_endpoint])
        self.assertTrue(all(call.args == (addresses,) for call in resolve.call_args_list))

    def test_rejects_wrong_world_shared_address_and_colocated_standby(self):
        mesh, topology, _ = layout()
        with patch.object(acceptance, "resolve_stores") as resolve:
            with self.assertRaisesRegex(ValueError, "test World and Space"):
                acceptance.fault_plan("different", mesh, topology, "a")
            topology["domains"]["b"]["ipv4"] = topology["domains"]["a"]["ipv4"]
            with self.assertRaisesRegex(ValueError, "distinct IPv4"):
                acceptance.fault_plan("lab", mesh, topology, "a")
            mesh, topology, _ = layout()
            mesh["standby"][0]["node"], mesh["standby"][2]["node"] = "spare-east", "spare-west"
            with self.assertRaisesRegex(ValueError, "standby outside"):
                acceptance.fault_plan("lab", mesh, topology, "a")
            resolve.assert_not_called()

    def test_rejects_a_gateway_hostname_remapped_to_another_domain(self):
        mesh, topology, addresses = layout()
        addresses[topology["domains"]["a"]["gateway"]["api"]] = [topology["domains"]["b"]["ipv4"]]
        with patch.object(acceptance, "resolve_stores", return_value=addresses), self.assertRaisesRegex(
            ValueError, "does not resolve to its declared domain",
        ):
            acceptance.fault_plan("lab", mesh, topology, "a")

    def test_rejects_two_worker_hosts_pointing_to_the_same_listening_socket(self):
        mesh, topology, _ = layout()
        topology["domains"]["a"]["workers"]["spare-east"]["api"] = "https://spare-east.dwe.example:8443"
        with patch.object(acceptance, "resolve_stores") as resolve, self.assertRaisesRegex(
            ValueError, "distinct API ports",
        ):
            acceptance.fault_plan("lab", mesh, topology, "a")
        resolve.assert_not_called()

    def test_checks_every_target_worker_at_the_original_address_before_permit(self):
        mesh, topology, addresses = layout()
        with patch.object(acceptance, "resolve_stores", return_value=addresses):
            plan = acceptance.fault_plan("lab", mesh, topology, "a")
        with patch.object(acceptance.socket, "create_connection") as connect:
            observed = acceptance.observe_target_workers(plan, reachable=True)
        self.assertEqual(connect.call_args_list, [call(("192.0.2.11", port), timeout=1) for port in (8443, 8444)])
        self.assertEqual({node: row["endpoint"] for node, row in observed.items()}, plan.failed_workers)
        self.assertTrue(all(row["addresses"] == {"192.0.2.11": "reachable"} for row in observed.values()))

        with patch.object(acceptance.socket, "create_connection", side_effect=TimeoutError), self.assertRaisesRegex(
            ValueError, "west: expected the target endpoint to be reachable before the fault",
        ):
            acceptance.observe_target_workers(plan, reachable=True)

    def test_rejects_an_outage_leaving_the_target_domain_standby_online(self):
        mesh, topology, addresses = layout()
        with patch.object(acceptance, "resolve_stores", return_value=addresses):
            plan = acceptance.fault_plan("lab", mesh, topology, "a")
        unreachable = {"observed_at": "sample", "addresses": {"192.0.2.11": "ECONNREFUSED"}}
        with (patch.object(acceptance, "observe_unreachable", side_effect=[unreachable, ValueError("still accepts TCP")]) as probe,
              self.assertRaisesRegex(ValueError, "spare-east: expected .* unreachable during the outage .*still accepts TCP")):
            acceptance.observe_target_workers(plan, reachable=False)
        self.assertEqual(probe.call_args_list, [call(origin, ["192.0.2.11"]) for origin in plan.failed_workers.values()])

    def test_fault_boundary_records_all_four_original_roles(self):
        mesh, topology, addresses = layout()
        with patch.object(acceptance, "resolve_stores", return_value=addresses):
            plan = acceptance.fault_plan("lab", mesh, topology, "a")
        unavailable = {"observed_at": "sample", "addresses": {"192.0.2.11": "ECONNREFUSED"}}
        with patch.object(acceptance, "observe_unreachable", return_value=unavailable) as probe:
            boundary = acceptance.observe_fault_boundary(plan)
        expected = {"gateway": plan.failed_gateway, "voter": plan.failed_voter,
                    **{f"worker:{node}": url for node, url in plan.failed_workers.items()}}
        self.assertEqual({role: row["endpoint"] for role, row in boundary["samples"].items()}, expected)
        self.assertLessEqual(boundary["started_monotonic_ns"], boundary["ended_monotonic_ns"])
        self.assertCountEqual(probe.call_args_list, [call(url, ["192.0.2.11"]) for url in expected.values()])

    def test_invalid_gateway_preconditions_fail_before_live_audit_or_test_input(self):
        mesh, topology, addresses = layout()
        mesh["secret"] = "test-credential"
        names = {"output": Path("unused"), "etcdctl": "etcdctl", "test_world": "lab",
                 "store_ca_file": None, "store_cert_file": None, "store_key_file": None}
        with (patch.object(acceptance, "resolve_stores", return_value=addresses),
              patch.object(acceptance, "audit_quorum") as audit,
              patch.object(acceptance, "gateway_input_at") as input_at):
            plan = acceptance.fault_plan("lab", mesh, topology, "a")
            with self.assertRaisesRegex(ValueError, "membership leases"):
                acceptance.exercise(SimpleNamespace(**names), mesh, "test-join", plan, {})
            audit.assert_not_called()
            input_at.assert_not_called()
