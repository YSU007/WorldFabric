from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from archive_container_group_rotation import audit_timings, container_action, receipt_rows


class ContainerGroupAuditTest(unittest.TestCase):
    def test_probe_timing_uses_last_healthy_and_later_recovery(self):
        phases = [("initial_view", "ok", 2), ("view_before_permit", "ok", 10),
                  ("view", "ok", 12), ("source_health", "transport_unavailable", 17),
                  ("view", "incomplete", 20), ("fresh_input", "ok", 22), ("view", "ok", 27)]
        samples = [{"phase": phase, "outcome": outcome, "end_ns": end} for phase, outcome, end in phases]
        expected = {"fresh_view_from_permit_ns": 16, "fresh_input_from_permit_ns": 11,
                    "client_recovery_upper_bound_ns": 16, "observed_view_gap_ns": 15}
        recovery = {"timeline": {"fault_permit_ns": 11}}
        self.assertEqual(audit_timings(recovery, samples, expected), expected)
        with self.assertRaisesRegex(ValueError, "timing differs"):
            audit_timings(recovery, samples, expected | {"observed_view_gap_ns": 17})

    def test_receipt_audit_rejects_wrong_voter_or_changed_copy(self):
        actor, ids = 1, ["old-input", "new-input"]
        rows = [{"id": "command:mmo:" + sha256(f"input:{actor}:{key}".encode()).hexdigest(),
                 "entity": actor, "found": True, "outcome": "applied", "revision": index}
                for index, key in enumerate(ids, 1)]
        voters = {"a": "11", "b": "22"}
        proofs = {endpoint: {"cluster_id": "101", "member_id": member, "receipts": rows}
                  for endpoint, member in voters.items()}
        self.assertEqual(receipt_rows(proofs, voters, "101", actor, ids), (rows, 4))
        with self.assertRaisesRegex(ValueError, "original voter identity"):
            receipt_rows(proofs, voters | {"a": "55"}, "101", actor, ids)
        proofs["b"]["receipts"] = [rows[0], rows[1] | {"revision": 99}]
        with self.assertRaisesRegex(ValueError, "voters disagree"):
            receipt_rows(proofs, voters, "101", actor, ids)

    def test_c_supplement_requires_original_ports_and_exact_rule_removal(self):
        topology = {"domains": {"c": {
            "store": "https://voter.example:2379", "peer": "https://voter.example:2380",
            "gateway": {"api": "https://gateway.example:443"}, "workers": {},
        }}}
        permitted = "2026-01-01T00:00:00Z"
        started = "2026-01-01T00:00:01Z"
        finished = "2026-01-01T00:00:02Z"
        action = {"scope": "application_container_and_test_publication", "host_ssh_reachable": True,
                  "permitted_at": permitted, "started_at": started, "fixture_unreachable_at": finished,
                  "ports": [2379, 2380, 443]}
        rule = {"site": "c", "host": "fixture", "rule": "temporary-rule"}
        release = rule | {"action": "release", "at": finished}
        with TemporaryDirectory() as directory:
            root = Path(directory)

            def put(name, value):
                (root / name).write_text(json.dumps(value), encoding="utf-8")

            put("fault-action.json", action)
            put("fault-publication.log", rule | {"action": "block", "at": started})
            put("recovery-publication.log", release)
            (root / "fault-docker.log").write_text("\n".join(f"Container service-{i} Killed" for i in range(4)), encoding="utf-8")
            permit = {"permit_recorded_at": permitted}
            result, paths = container_action(root, "c", "world", topology, permit)
            self.assertTrue(result["test_port_inbound_block_removed"])
            self.assertIn("recovery-publication.log", paths)
            put("recovery-publication.log", release | {"rule": "different-rule"})
            with self.assertRaisesRegex(ValueError, "matching removal"):
                container_action(root, "c", "world", topology, permit)
            put("fault-action.json", action | {"ports": [2379, 2380]})
            with self.assertRaisesRegex(ValueError, "listener set"):
                container_action(root, "c", "world", topology, permit)
