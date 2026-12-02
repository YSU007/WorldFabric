from copy import deepcopy
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from gateway_recovery_acceptance import operation_id
from loaded_gateway_majority import collect_gateway_majority, leader_from_raw, verify_gateway_majority


URLS = tuple(f"http://127.0.0.1:{40000 + i}" for i in range(3))
VOTERS = tuple(18446744073709551400 + i for i in range(3))
CLUSTER = 15953437425066497843
NONCE = "e" * 32
PLAYER = 25001
IDS = tuple(operation_id(PLAYER, f"{NONCE}-{suffix}") for suffix in ("walk", "hold", "resumed"))


def status(indices, leader):
    return {
        "statuses": [{"Endpoint": URLS[i], "Status": {
            "header": {"cluster_id": CLUSTER, "member_id": VOTERS[i]}, "leader": VOTERS[leader],
        }} for i in indices],
        "health": [{"endpoint": URLS[i], "health": True} for i in indices],
    }


def receipt(index, node, epoch, revision, version):
    return {"id": IDS[index], "found": True, "outcome": "applied", "owner": node,
            "epoch": epoch, "revision": revision, "version": version, "view_version": 2}


class GatewayMajorityTests(unittest.TestCase):
    def setUp(self):
        self.layout = {"configured_members": [{"name": f"capacity-{i}", "client": endpoint}
                                              for i, endpoint in enumerate(URLS)]}
        self.fault = {
            "member": "capacity-0", "endpoint": URLS[0],
            "before": status((0, 1, 2), 0), "after": status((1, 2), 2),
            "before_write": {"put": {"header": {"revision": 59407}}},
            "after_write": {"put": {"header": {"revision": 59426}}},
        }
        self.leader = leader_from_raw(self.fault, self.layout)
        source, successor = "node-4", "standby-4"
        retained = [receipt(0, source, 1, 27182, 3), receipt(1, source, 1, 27183, 4)]
        acknowledged = retained + [receipt(2, successor, 2, 76530, 5)]
        self.scope = {"world": "dwe-linux-recovery-fixture", "space": "overworld"}
        self.recovery = {
            **self.scope, "evidence_version": 1, "status": "passed", "player": PLAYER,
            "source": source, "successor": successor, "timeline": {"first_recovered_input_ns": 100},
            "before": {"entity": PLAYER, "node": source, "epoch": 1, "cell": "cell-4", "record_revision": 27192,
                       "receipts": deepcopy(retained) + [{"id": IDS[2], "found": False}]},
            "after_replay": {"entity": PLAYER, "node": successor, "epoch": 2, "cell": "cell-4", "record_revision": 76530,
                             "receipts": acknowledged},
        }
        receipts = [{"entity": PLAYER, "digest": digit * 64, **row}
                    for digit, row in zip("abc", acknowledged, strict=True)]
        self.evidence = {"sample_monotonic_ns": [110, 120], "reads": {
            URLS[i]: {**self.scope, "cluster_id": str(CLUSTER), "member_id": str(VOTERS[i]),
                      "snapshot_revision": 76530 + i, "receipts": deepcopy(receipts)} for i in (1, 2)
        }}

    def verify(self, *, bot_exit=130):
        return verify_gateway_majority(self.evidence, self.recovery, NONCE, self.leader, bot_exit_ns=bot_exit)

    def test_matches_original_voter_snapshots_and_the_armed_actor(self):
        proof = self.verify()
        self.assertEqual(proof["sample_monotonic_ns"], [110, 120])
        self.assertEqual(proof["surviving_voters"], {URLS[i]: str(VOTERS[i]) for i in (1, 2)})
        self.assertEqual(proof["original_cluster_id"], str(CLUSTER))
        self.assertEqual(proof["snapshot_revisions"], {URLS[1]: 76531, URLS[2]: 76532})
        self.assertEqual(proof["retained_receipts"], 2)
        self.assertEqual(proof["resumed_revision"], 76530)
        self.assertEqual([row["digest"] for row in proof["receipts"]], [digit * 64 for digit in "abc"])

    def test_rejects_wrong_voter_cluster_scope_and_snapshot(self):
        read = self.evidence["reads"][URLS[2]]
        for field, replacement, pattern in (
            ("member_id", str(VOTERS[1]), "serving voter"),
            ("cluster_id", "3", "cluster"),
            ("world", "wrong", "scope"),
            ("snapshot_revision", 76529, "precedes"),
        ):
            with self.subTest(field=field):
                saved = read[field]
                read[field] = replacement
                with self.assertRaisesRegex(ValueError, pattern):
                    self.verify()
                read[field] = saved
        read.pop("member_id")
        with self.assertRaisesRegex(ValueError, "serving voter"):
            self.verify()

    def test_rejects_missing_extra_or_changed_receipts(self):
        read = self.evidence["reads"][URLS[2]]
        rows = read["receipts"]
        for update, pattern in (
            (lambda items: items.pop(), "exact receipt keys"),
            (lambda items: items.append(dict(items[0], id="extra")), "exact receipt keys"),
            (lambda items: items[0].update(digest="f" * 64), "digests differ"),
            (lambda items: items[1].update(version=9), "disagrees"),
            (lambda items: items[2].update(epoch=1), "disagrees"),
        ):
            with self.subTest(pattern=pattern):
                read["receipts"] = deepcopy(rows)
                update(read["receipts"])
                with self.assertRaisesRegex(ValueError, pattern):
                    self.verify()

    def test_rejects_bad_window_or_cross_fault_revision_order(self):
        with self.assertRaisesRegex(ValueError, "outside"):
            self.verify(bot_exit=120)
        self.evidence["sample_monotonic_ns"] = [100, 120]
        with self.assertRaisesRegex(ValueError, "outside"):
            self.verify()
        self.evidence["sample_monotonic_ns"] = [110, 120]
        for phase, invalid in (("before_write", 27183), ("after_write", 76530)):
            with self.subTest(phase=phase):
                row = self.leader[phase]
                saved = row["revision"]
                row["revision"] = invalid
                with self.assertRaisesRegex(ValueError, "not ordered"):
                    self.verify()
                row["revision"] = saved

    def test_collects_once_per_original_survivor_and_rejects_other_deployments(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            artifacts = root / "recovery"
            artifacts.mkdir()
            armed = {"nonce": NONCE, **{key: self.recovery[key] for key in ("player", "source", "successor")}}
            for path, report in (
                (root / "etcd-layout.json", self.layout), (root / "leader-fault.json", self.fault),
                (artifacts / "recovery.json", self.recovery), (artifacts / "armed.json", armed),
            ):
                path.write_text(json.dumps(report))
            marker = artifacts / "fault-applied"
            marker.write_text(NONCE + "\n")
            scope = {**self.scope, "store_endpoints": list(URLS)}
            reads = self.evidence["reads"]

            def reply(command, **kwargs):
                endpoint = command[command.index("-store") + 1]
                return subprocess.CompletedProcess(command, 0, json.dumps(reads[endpoint]).encode(), b"")

            with (patch("loaded_gateway_majority.subprocess.run", side_effect=reply) as invoke,
                  patch("loaded_gateway_majority.time.monotonic_ns", side_effect=[110, 120])):
                proof = collect_gateway_majority(root, "/fixture/bin/worldctl", scope=scope)
                self.assertEqual(proof, self.evidence)
                self.assertEqual(invoke.call_count, 2)
                for call, endpoint in zip(invoke.call_args_list, URLS[1:], strict=True):
                    args = call.args[0]
                    self.assertEqual(args, ["/fixture/bin/worldctl", "inspect-receipts", "-world", self.scope["world"],
                                            "-space", self.scope["space"], "-store", endpoint, "-timeout", "5s",
                                            "-receipt", f"{PLAYER}:{IDS[0]}", "-receipt", f"{PLAYER}:{IDS[1]}",
                                            "-receipt", f"{PLAYER}:{IDS[2]}"])
                    self.assertEqual(call.kwargs["timeout"], 7)

            with patch("loaded_gateway_majority.subprocess.run") as invoke:
                with self.assertRaisesRegex(ValueError, "configured voters"):
                    collect_gateway_majority(root, "worldctl", scope=dict(scope, store_endpoints=URLS[1:]))
                marker.write_text("a" * 32 + "\n")
                with self.assertRaisesRegex(ValueError, "fault marker"):
                    collect_gateway_majority(root, "worldctl", scope=scope)
                marker.write_text(NONCE + "\n")
                (artifacts / "recovery.json").write_text(json.dumps(dict(self.recovery, evidence_version=True)))
                with self.assertRaisesRegex(ValueError, "armed session"):
                    collect_gateway_majority(root, "worldctl", scope=scope)
                invoke.assert_not_called()


if __name__ == "__main__":
    unittest.main()
