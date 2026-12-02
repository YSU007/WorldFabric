from copy import deepcopy
import unittest
from unittest.mock import patch

import host_loss_acceptance as live
from gateway_recovery_acceptance import operation_id
from host_loss_acceptance_test import layout
import verify_host_loss_acceptance as offline


def tcp_roles(plan):
    def sample(origin, outcome="ECONNREFUSED"):
        return {"endpoint": origin, "observed_at": "2026-12-02T00:00:00+00:00",
                "addresses": {plan.failed_address: outcome}}

    roles = {"gateway": plan.failed_gateway, "voter": plan.failed_voter,
             **{f"worker:{node}": endpoint for node, endpoint in plan.failed_workers.items()}}
    report = {"target_roles_tcp_at_fault": {"started_monotonic_ns": 30, "ended_monotonic_ns": 40,
                                            "samples": {role: sample(endpoint) for role, endpoint in roles.items()}}}
    for phase in ("armed", "before_new_sessions", "after_new_sessions"):
        outcome = "reachable" if phase == "armed" else "ECONNREFUSED"
        report[f"target_workers_tcp_{phase}"] = {node: sample(url, outcome) for node, url in plan.failed_workers.items()}
    for phase, start in (("before", 70), ("after", 100)):
        report[f"failed_gateway_{phase}_new_sessions"] = {"endpoint": plan.failed_gateway, "phase": "gateway_health",
                                                          "outcome": "transport_unavailable", "start_ns": start,
                                                          "end_ns": start + 1}
        report[f"failed_gateway_original_tcp_{phase}"] = sample(plan.failed_gateway)
    return report


class OperatorHostLossOfflineTests(unittest.TestCase):
    def setUp(self):
        self.mesh, self.topology, self.resolved = layout()
        self.plan, _ = live.exported_fault_plan("lab", self.mesh, self.topology, "a")

    def test_legacy_continuity_omits_only_unobserved_session_busy_counter(self):
        previous = {"status": "verified", "timings": {"wait": 7}}
        self.assertTrue(offline.continuity_matches(previous, previous | {"session_busy_probes": 0}))
        self.assertFalse(offline.continuity_matches(previous, previous | {"session_busy_probes": 1}))
        self.assertFalse(offline.continuity_matches(previous, {"status": "verified", "session_busy_probes": 0}))

    def test_offline_plan_preserves_original_listener_bindings_without_dns(self):
        with patch.object(live, "resolve_stores", side_effect=AssertionError("offline DNS request")):
            plan, declared = live.exported_fault_plan("lab", self.mesh, self.topology, "a")
        self.assertEqual(plan, self.plan)
        self.assertEqual(declared, self.resolved)

    def test_target_domain_outage_must_precede_first_direct_source_probe(self):
        report = tcp_roles(self.plan)
        recovery = {"timeline": {"operator_applied_observed_ns": 20, "first_recovered_input_ns": 60,
                                 "first_recovered_view_ns": 55}}
        probes = [{"phase": "source_health", "start_ns": 40, "end_ns": 50}]
        roles, opened, closed = offline.verify_tcp_roles(report, self.plan, recovery, probes)
        self.assertEqual(set(roles), {"gateway", "voter", "worker:west", "worker:spare-east"})
        self.assertEqual((opened, closed), (71, 100))
        for change, message in (
            (lambda row: row.update(ended_monotonic_ns=45), "before source health"),
            (lambda row: row["samples"].pop("worker:spare-east"), "both Workers"),
            (lambda row: row["samples"]["worker:spare-east"]["addresses"].update({self.plan.failed_address: "reachable"}),
             "original TCP endpoint"),
        ):
            bad = deepcopy(report)
            change(bad["target_roles_tcp_at_fault"])
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                offline.verify_tcp_roles(bad, self.plan, recovery, probes)

    def test_quorum_reports_cannot_be_reused_outside_the_round(self):
        def stamp(second):
            return f"2026-12-02T00:00:{second:02d}+00:00"

        report = {"started_at": stamp(10), "finished_at": stamp(18)}
        recovery = {"started_at": stamp(12), "finished_at": stamp(14)}
        quorum = {phase: {"recorded_at": stamp(second)} for phase, second in
                  {"before": 11, "armed": 13, "after": 15, "final": 16}.items()}
        offline.verify_capture_order(report, recovery, quorum)
        quorum["final"]["recorded_at"] = stamp(1)
        with self.assertRaisesRegex(ValueError, "same recorded fault round"):
            offline.verify_capture_order(report, recovery, quorum)

    def test_receipts_must_be_scoped_ordered_and_from_original_voters(self):
        scope = {"world": "lab", "space": "overworld"}
        voters = {"a": "12", "b": "17"}
        quorum = {"cluster_id": "10", "member_ids": voters}
        player = 7
        inputs = ["a" * 32 + "-walk", "a" * 32 + "-hold"]
        session = {"scope": scope, "entity": player, "input_ids": inputs}
        rows = [{"entity": player, "id": operation_id(player, command), "found": True, "owner": "east",
                 "outcome": "applied", "digest": "a" * 64, "revision": rev, "epoch": 1, "version": rev, "view_version": rev}
                for rev, command in zip((6, 7), inputs)]
        evidence = {endpoint: {**scope, "cluster_id": "10", "member_id": member,
                               "snapshot_revision": 8, "receipts": deepcopy(rows)} for endpoint, member in voters.items()}
        self.assertEqual(offline.captured_receipts(scope, quorum, session, "east", evidence, 5), rows)
        for change, message in (
            (lambda proof: proof.update(member_id="12"), "different original voter"),
            (lambda proof: proof.update(world="other"), "different scope"),
            (lambda proof: proof["receipts"][0].update(owner="spare-east"), "expected authority"),
        ):
            bad = deepcopy(evidence)
            change(bad["b"])
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                offline.captured_receipts(scope, quorum, session, "east", bad, 5)
