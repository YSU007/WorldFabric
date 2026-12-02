from base64 import b64encode
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from gateway_recovery_acceptance import operation_id
import verify_container_host_loss as loss
from verify_gateway_recovery_test import MODES, SECOND, artifacts, write


def hex_id(value):
    return f"{value:064x}"


def durable_writes(quorum, world):
    result = {}
    for index, (writer, writer_member) in enumerate(quorum["member_ids"].items(), 1):
        revision = 24 + index
        key = f"/dwe-host-loss/{world}/{index}"
        value = f"{index:032x}"
        header = {"cluster_id": int(quorum["cluster_id"]), "revision": revision, "member_id": int(writer_member)}
        item = {"key": b64encode(key.encode()).decode(), "value": b64encode(value.encode()).decode(),
                "version": 1, "create_revision": revision, "mod_revision": revision}
        reads = {reader: {"revision": revision, "serving_member_id": member, "response": {
            "header": {**header, "member_id": int(member)}, "count": 1, "kvs": [item.copy()],
        }} for reader, member in quorum["member_ids"].items()}
        result[writer] = {"key": key, "value": value, "put_response": {"header": header},
                          "confirmed_revision": revision, "linearizable_reads": reads}
    return result


def session(scope, role, primary, entity, start):
    return {"scope": scope, "endpoint": loss.origin(role), "cell": primary, "entity": entity,
            "joined_monotonic_ns": start * SECOND, "input_ack_monotonic_ns": (start + 1) * SECOND,
            "input_ids": [f"{entity:032x}-walk", f"{entity:032x}-hold"]}


def receipt_rows(quorum, actor, owner, first, horizon, member_id):
    entity = actor["entity"]
    entries = [{"entity": entity, "id": operation_id(entity, key), "revision": first + i,
                "owner": owner, "epoch": 1, "version": 2 + i, "view_version": 1,
                "digest": sha256(key.encode()).hexdigest(), "outcome": "applied", "found": True}
               for i, key in enumerate(actor["input_ids"])]
    return {endpoint: {**actor["scope"], "cluster_id": quorum["cluster_id"], "snapshot_revision": horizon,
                       "receipts": [row.copy() for row in entries], **({"member_id": member} if member_id else {})}
            for endpoint, member in quorum["member_ids"].items()}


def make_case(root, group, index, cluster, member_id):
    stopped = loss.GROUPS[group]
    failed, primary, _, lost = stopped
    successor = f"spare-{primary}"
    gateways = sorted(set(loss.HOST_GROUP_GATEWAYS.values()) - {lost})
    scope = {"world": f"fixture-{group}", "space": "map"}
    files = artifacts(MODES[1])
    recovery = files["recovery.json"]
    recovery.update(**scope, cell=primary, gateway_scope=scope, source=primary, successor=successor,
                    endpoints={"gateway": loss.origin(gateways[0]), "source": loss.origin(primary),
                               "successor": loss.origin(successor)})
    for node, phase in ((primary, "before"), (successor, "after"), (successor, "after_replay")):
        row = recovery[phase]
        row.update(node=node, cell=primary)
        for receipt in row["receipts"]:
            if receipt["found"]:
                receipt["owner"] = primary if receipt["epoch"] == 1 else successor
    for file in ("armed.json", "fault-permit.json"):
        files[file].update(source=primary, successor=successor, source_endpoint=loss.origin(primary),
                           successor_endpoint=loss.origin(successor))
    (root / group / "gateway-fault").mkdir(parents=True)
    write(root / group / "gateway-fault", files)

    containers = {role: {"alias": f"{role}.dwe.example", "address": f"192.0.2.{i}",
                         "container_id": hex_id(index * 100 + i), "sandbox_id": hex_id(index * 100 + 40 + i),
                         "network_namespace": f"net:[{index * 100 + i}]", "pid": index * 100 + i}
                  for i, role in enumerate(sorted(loss.ROLE_NAMES), 1)}
    kills = [{"role": role, "container_id": containers[role]["container_id"], "exit_code": 137} for role in stopped]
    survivor_ids = {role: row["container_id"] for role, row in containers.items() if role not in stopped}

    def quorum(roles, leader):
        addresses = {loss.origin(role, 2379): containers[role]["address"] for role in roles}
        members = {loss.origin(role, 2379): str(100 + ord(role[-1])) for role in roles}
        endpoint = loss.origin(leader, 2379)
        return {"cluster_id": cluster, "member_ids": members, "leader_id": members[endpoint],
                "leader_endpoint": endpoint, "endpoints": list(members),
                "linearizable_health": list(members), "resolved": addresses}

    voter_roles = sorted(loss.VOTER_ROLES)
    remaining = [role for role in voter_roles if role != failed]
    full = quorum(voter_roles, failed)
    after = quorum(remaining, remaining[0])
    original = session(scope, lost, primary, 1, 3)
    new = {role: session(scope, role, primary, i, 61 + i) for i, role in enumerate(gateways, 2)}
    for i, owner in enumerate(new.values()):
        owner["receipts"] = receipt_rows(after, owner, successor, 27 + 2 * i, 28 + 2 * i, member_id)
    ingress = {"continuing_gateway_role": gateways[0], "lost_gateway_role": lost, "surviving_gateway_roles": gateways,
               "continuing_session_entity": recovery["player"], "fault_permit_monotonic_ns": 30 * SECOND,
               "lost_session_before": original, "lost_gateway_after": {"endpoint": original["endpoint"],
                   "outcome": "transport_unavailable", "phase": "gateway_health", "start_ns": 60 * SECOND, "end_ns": 61 * SECOND},
               "lost_receipts_before": receipt_rows(full, original, primary, 10, 12, member_id),
               "lost_receipts_after": receipt_rows(after, original, primary, 10, 26, member_id), "new_sessions": new}
    return {**scope, "status": "passed", "fault_group": group, "cleaned": True, "containers_before": containers,
            "surviving_containers": survivor_ids, "fault": kills,
            "network": {"id": hex_id(index), "subnet": "192.0.2.0/24", "internal": True},
            "workers_before": {primary: {"cell": primary, "incarnation": recovery["source_before"]["incarnation"]},
                               successor: {"cell": primary, "incarnation": recovery["successor_before"]["incarnation"]}},
            "quorum_initial": full, "quorum_before": full, "quorum_armed": full, "quorum_after": after,
            "gateway_recovery": {"fault": {**kills[1], "group": kills}, "timings": recovery["timings"],
                                 "receipt_evidence": recovery["receipt_evidence"]},
            "ingress": ingress, "writes_after": durable_writes(after, scope["world"])}


class ContainerHostLossOfflineTests(unittest.TestCase):
    def manifest(self, *, member_id=False, repeated_cluster=False):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        report = {"status": "passed", "scope": loss.SCOPE, "fault_kind": "whole_group_sigkill",
                  "gateway_mode": "one_ingress_per_group",
                  "group_roles": {group: list(roles) for group, roles in loss.GROUPS.items()},
                  "cases": {group: make_case(root, group, i, "45" if repeated_cluster else str(45 + i), member_id)
                            for i, group in enumerate(loss.GROUPS, 1)}}
        self.write_report(root, report)
        return root, report

    def write_report(self, root, report):
        (root / loss.MANIFEST).write_text(json.dumps(report))

    def test_cli_rebuilds_each_case_from_raw_files_without_trusting_summary(self):
        root, _ = self.manifest()
        (root / "a" / "gateway-verification.json").write_text('{"status":"failed"}')
        run = subprocess.run([sys.executable, "-B", str(Path(loss.__file__)), str(root)], check=True, capture_output=True, text=True)
        verified = json.loads(run.stdout)
        self.assertEqual(verified["scope"], loss.SCOPE)
        self.assertEqual(verified["physical_host_verification"], "not_observed")
        self.assertEqual(verified["gateway_receipt_member_identity"], "endpoint_bound")
        self.assertEqual(set(verified["cases"]), set(loss.GROUPS))
        self.assertEqual(list(verified["cases"]["a"]["new_sessions"]), ["gateway-b", "gateway-c"])
        (root / "a" / "gateway-fault" / "fault-applied").write_text("wrong nonce")
        with self.assertRaisesRegex(ValueError, "group a: fault marker"):
            loss.verify_run(root)

    def test_strict_member_binding_supports_new_and_legacy_archives(self):
        legacy, _ = self.manifest()
        with self.assertRaisesRegex(ValueError, "lack same-read"):
            loss.verify_run(legacy, require_receipt_member_id=True)
        root, report = self.manifest(member_id=True)
        self.assertEqual(loss.verify_run(root, require_receipt_member_id=True)["gateway_receipt_member_identity"], "same_read")
        reads = report["cases"]["a"]["ingress"]["lost_receipts_after"]
        first, second = reads.values()
        first["member_id"] = second["member_id"]
        self.write_report(root, report)
        with self.assertRaisesRegex(ValueError, "different original voter"):
            loss.verify_run(root)

    def test_rejects_wrong_roles_or_lost_evidence(self):
        for edit, problem in (
            (lambda r: r["cases"].pop("c"), "all three"),
            (lambda r: r["cases"]["a"]["fault"][0].update(exit_code=1), "original stopped container"),
            (lambda r: r["cases"]["a"]["surviving_containers"].update({"gateway-b": hex_id(0)}), "survivor"),
            (lambda r: r["cases"]["a"]["quorum_after"]["member_ids"].update({loss.origin("etcd-c", 2379): "42"}),
             "original quorum"),
            (lambda r: r["cases"]["a"]["ingress"]["lost_gateway_after"].update(outcome="http_503"), "bracket the fault"),
        ):
            with self.subTest(problem=problem):
                root, report = self.manifest()
                edit(report)
                self.write_report(root, report)
                with self.assertRaisesRegex(ValueError, problem):
                    loss.verify_run(root)

    def test_rejects_wrong_receipt_or_session_order(self):
        root, report = self.manifest()
        case = report["cases"]["a"]
        sessions = case["ingress"]["new_sessions"]
        first = sessions["gateway-b"]
        original = first["receipts"]
        receipt = next(iter(original.values()))["receipts"][0]
        good = receipt["digest"]
        receipt["digest"] = hex_id(3)
        self.write_report(root, report)
        with self.assertRaisesRegex(ValueError, "voters disagree"):
            loss.verify_run(root)
        receipt["digest"] = good
        sessions["gateway-c"]["joined_monotonic_ns"] = first["joined_monotonic_ns"]
        self.write_report(root, report)
        with self.assertRaisesRegex(ValueError, "distinct new session after the fault"):
            loss.verify_run(root)

    def test_rejects_reusing_fixture_clusters_or_identical_write_reads(self):
        repeated, _ = self.manifest(repeated_cluster=True)
        with self.assertRaisesRegex(ValueError, "separate clusters"):
            loss.verify_run(repeated)
        root, report = self.manifest()
        writes = report["cases"]["a"]["writes_after"]
        reads = next(iter(writes.values()))["linearizable_reads"]
        reader, another = reads
        reads[reader] = reads[another]
        self.write_report(root, report)
        with self.assertRaisesRegex(ValueError, "intended original voter"):
            loss.verify_run(root)


if __name__ == "__main__":
    unittest.main()
