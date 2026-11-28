import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from verify_gateway_recovery_test import SECOND, artifacts, write
from verify_multihost_tls_loaded import SCOPE, STORES, origin, verify_run


COMMIT = "f" * 40
OFFSET = 1_716_768_424 * SECOND
START = 22 * SECOND + OFFSET
STOP = START + 48 * SECOND


def gateway():
    files = artifacts("operator_observed_endpoint_fault")
    row = files["recovery.json"]
    endpoints = {"source": origin("west"), "successor": origin("spare-west"), "gateway": origin("gateway")}
    row.update(endpoints=endpoints, successor="spare-west", cell="west")
    for name in ("before", "after", "after_replay"):
        row[name]["cell"] = "west"
        if name != "before":
            row[name]["node"] = "spare-west"
            row[name]["receipts"][-1]["owner"] = "spare-west"
    for name in ("armed.json", "fault-permit.json"):
        files[name].update(source_endpoint=endpoints["source"], successor_endpoint=endpoints["successor"],
                           successor="spare-west")
    return files


def bot_report(started=24, overran=1, input_successes=95):
    attempted = min(started * 4, input_successes + 1)
    operations = {"input": {"attempts": attempted, "errors": attempted - input_successes},
                  "observe": {"attempts": started * 2, "errors": 0},
                  "profile_tick": {"attempts": started, "errors": 0}}
    totals = {key: sum(count[key] for count in operations.values()) for key in ("attempts", "errors")}
    return {
        "os": "linux", "scenario": "mmo", "backend": "mesh", "paced": True, "git_commit": COMMIT,
        "git_modified": False, "world_nodes": 2, "ingress_endpoints": 2, "distribution": "cross-all",
        "entities_requested": 32, "entities_spawned": 32, "movers": 4, "observers": 2, "parallelism": 4,
        "round_interval_ns": 2 * SECOND, "duration_requested_ns": STOP - START,
        "workload_started_unix_ns": START, "workload_ended_unix_ns": STOP,
        "setup": {"errors": 0}, "workload": {**totals, "elapsed_ns": STOP - START, "operations": operations},
        "rounds_requested": 24, "rounds_completed": started,
        "round_schedule": {"started": started, "missed": 24 - started, "interrupted": 0, "overran_slot": overran},
        "cadence_lag_ns": {"max": SECOND // 10},
    }


def operator(with_infrastructure=True):
    data = {
        "status": "captured", "scope": SCOPE, "world": "test-world", "space": "map",
        "source": "west", "successor": "spare-west", "source_exit_code": 137,
        "bot_alive_at_fault": True, "bot_alive_at_recovery": True, "bot_exit_code": 1,
        "clock_before": {"monotonic_ns": 5 * SECOND, "unix_ns": OFFSET + 5 * SECOND},
        "clock_after": {"monotonic_ns": 80 * SECOND, "unix_ns": OFFSET + 80 * SECOND},
        "bot_start_marker_unix_ns": START, "fault_requested_monotonic_ns": 32 * SECOND,
        "source_exit_observed_monotonic_ns": 37 * SECOND, "gateway_verified_monotonic_ns": 62 * SECOND,
        "commit": COMMIT, "binary_sha256": {"bot": "b" * 64},
        "requested": {"entities": 32, "movers": 4, "observers": 2, "duration_ns": STOP - START,
                      "round_interval_ns": 2 * SECOND, "parallelism": 4, "distribution": "cross-all"},
    }
    if not with_infrastructure:
        return data
    roles = ("etcd-a", "etcd-b", "etcd-c", "west", "east", "spare-west", "gateway", "audit", "bot")
    network = {role: {"container_id": f"{i:064x}", "sandbox_id": f"{i + 10:064x}", "pid": i + 100,
                      "address": f"172.26.0.{i}", "alias": role + ".dwe.example",
                      "network_namespace": f"net:[{i + 1000}]"}
               for i, role in enumerate(roles, 1)}
    members = dict(zip(STORES, ("11", "12", "13"), strict=True))
    quorum = {"cluster_id": "20", "member_ids": members, "leader_id": "11", "leader_endpoint": STORES[0],
              "endpoints": list(STORES), "linearizable_health": list(STORES),
              "resolved": {url: network[role]["address"] for url, role in zip(STORES, roles[:3], strict=True)}}
    data.update(source_real_entities_at_fault=26, source_active_entities_at_fault=3, source_worker_incarnation="primary-instance",
                source_metrics_observed_monotonic_ns=29 * SECOND,
                bot_container_id=network["bot"]["container_id"], source_container_id=network["west"]["container_id"],
                namespaces=network, quorum_before=quorum, quorum_after={**quorum, "leader_id": "13", "leader_endpoint": STORES[2]})
    return data


SOURCE_METRICS = ('dwe_world_worker_info{world="test-world",space="map",node="west",cell="west",incarnation="primary-instance"} 1\n'
                  'dwe_world_real_entities 26\ndwe_world_active_entities 3\n')


def fixture(directory, actor=None, bot=None, recovery=None, metrics=SOURCE_METRICS):
    (directory / "operator.json").write_text(json.dumps(operator() if actor is None else actor) + "\n")
    (directory / "bot-report.json").write_text(json.dumps(bot_report() if bot is None else bot) + "\n")
    directory = Path(directory)
    (directory / "source-at-permit.prom").write_text(metrics)
    observed = directory / "gateway-fault"
    observed.mkdir()
    write(observed, gateway() if recovery is None else recovery)


class VerifyMultihostTLSLoadedTests(unittest.TestCase):
    def test_binds_gateway_receipts_real_clock_and_loaded_fixtures(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            fixture(directory)
            got = verify_run(directory)
            self.assertEqual(got["status"], "verified")
            self.assertEqual(got["scope"], SCOPE)
            self.assertEqual(got["source_exit_code"], 137)
            self.assertEqual(got["workload"]["application_error_scope"], "entire_workload_window")
            self.assertEqual(got["workload"]["application_errors"], 1)
            self.assertEqual(got["gateway_recovery"]["receipt_evidence"], {"acknowledged_before": 2, "retained": 2,
                                                                          "lost": 0, "changed": 0})
            self.assertEqual(got["source_load"]["status"], "verified")
            self.assertEqual(got["source_load"]["sha256"], hashlib.sha256(SOURCE_METRICS.encode()).hexdigest())
            self.assertEqual(got["source_load"]["age_at_kill_request_ns"], 3 * SECOND)
            self.assertEqual(got["quorum_continuity"]["leader_after"], "13")
            self.assertEqual(got["sha256"], {name: hashlib.sha256((directory / name).read_bytes()).hexdigest()
                                             for name in ("operator.json", "bot-report.json")})
            overlap = got["overlap"]
            self.assertEqual(overlap["clock_offset_samples_ns"], [OFFSET, OFFSET])
            self.assertEqual(overlap["events_monotonic_ns"]["first_recovered_input"], 59 * SECOND)
            self.assertEqual(overlap["events_monotonic_ns"]["first_recovered_view"], 56 * SECOND)
            bounds = overlap["event_bounds_unix_ns"]
            earliest = bounds["kill_requested"][0]
            latest = max(bounds[phase][1] for phase in ("first_recovered_view", "first_recovered_input"))
            slots = [START + 2 * SECOND * index for index in range(24)]
            timely = sum(slot + 2 * SECOND < earliest for slot in slots)
            late = sum(slot > latest for slot in slots)
            self.assertEqual(got["input_lower_bounds"]["successes_before_kill_request_at_least"], 95 - 4 * (24 - timely + 1))
            self.assertEqual(got["input_lower_bounds"]["successes_after_gateway_recovery_at_least"], 95 - 4 * (24 - late))

    def test_retains_window_failures_and_flags_unproved_post_fault_activity(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            fixture(directory, actor=operator(False), bot=bot_report(started=8, overran=7, input_successes=20))
            got = verify_run(directory)
            self.assertTrue(got["operator_observed_bot_process_overlap"])
            self.assertEqual(got["source_load"]["status"], "unreported")
            self.assertFalse(got["input_lower_bounds"]["after_gateway_recovery_proven"])
            self.assertEqual(got["input_lower_bounds"]["successes_after_gateway_recovery_at_least"], 0)
            self.assertEqual(got["workload"]["round_schedule"]["missed"], 16)
            self.assertTrue(got["workload"]["round_schedule"]["failures"])

    def test_rejects_wrong_fault_clock_and_scope_evidence(self):
        cases = (
            ("kill before permit", {"fault_requested_monotonic_ns": 29 * SECOND}, "kernel clock order"),
            ("exit after observed", {"source_exit_observed_monotonic_ns": 40 * SECOND}, "kernel clock order"),
            ("clock moved", {"clock_after": {"monotonic_ns": 80 * SECOND, "unix_ns": OFFSET + 81 * SECOND}}, "offset changed"),
            ("no SIGKILL", {"source_exit_code": 0}, "hard kill"),
            ("no Bot overlap", {"bot_alive_at_recovery": False}, "hard kill"),
            ("scope", {"world": "another"}, "expected scope"),
            ("wrong container", {"source_container_id": "0" * 64}, "different container"),
            ("old source gauge", {"source_metrics_observed_monotonic_ns": 28 * SECOND}, "source metrics were not observed"),
            ("source gauge after permit", {"source_metrics_observed_monotonic_ns": 31 * SECOND}, "source metrics were not observed"),
        )
        for name, changes, error in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temp:
                out = Path(temp)
                fixture(out, actor={**operator(), **changes})
                with self.assertRaisesRegex(ValueError, error):
                    verify_run(out)

    def test_rejects_client_recovery_past_the_bot_boundary(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            run = bot_report(started=18, overran=1, input_successes=70)
            run["duration_requested_ns"] = 36 * SECOND
            run["workload"]["elapsed_ns"] = 36 * SECOND
            run["workload_ended_unix_ns"] = START + 36 * SECOND
            run["rounds_requested"] = 18
            run["round_schedule"]["missed"] = 0
            actor = operator()
            actor["requested"]["duration_ns"] = 36 * SECOND
            fixture(directory, actor=actor, bot=run)
            with self.assertRaisesRegex(ValueError, "outside the Bot window"):
                verify_run(directory)

    def test_rejects_mismatched_build_offer_counters_and_metric_identity(self):
        for name, mutate, error in (
            ("build", lambda b: b.update(git_commit="a" * 40), "expected built Linux MMO"),
            ("ingress", lambda b: b.update(ingress_endpoints=1), "two active ingress"),
            ("shape", lambda b: b.update(observers=5), "requested observers"),
            ("counts", lambda b: b["workload"].update(attempts=1), "counters are inconsistent"),
            ("rounds", lambda b: b["round_schedule"].update(overran_slot=25), "round schedule"),
        ):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temp:
                run = bot_report()
                mutate(run)
                directory = Path(temp)
                fixture(directory, bot=run)
                with self.assertRaisesRegex(ValueError, error):
                    verify_run(directory)
        for metrics, error in (
            (SOURCE_METRICS.replace("primary-instance", "foreign-instance"), "metrics identity"),
            (SOURCE_METRICS.replace("active_entities 3", "active_entities 33"), "source gauge disagrees"),
        ):
            with self.subTest(metrics=metrics), tempfile.TemporaryDirectory() as temp:
                directory = Path(temp)
                fixture(directory, metrics=metrics)
                with self.assertRaisesRegex(ValueError, error):
                    verify_run(directory)

    def test_checks_namespace_distinctness_quorum_and_gateway_input_hash(self):
        for mutate, error in (
            (lambda a: a["namespaces"]["bot"].update(pid=a["namespaces"]["west"]["pid"]), "fixture roles share pid"),
            (lambda a: a["quorum_after"].update(cluster_id="21"), "voter identities changed"),
            (lambda a: a["quorum_after"].update(linearizable_health=list(STORES[:2])), "three live native TLS voters"),
        ):
            with tempfile.TemporaryDirectory() as temp:
                actor = operator()
                mutate(actor)
                out = Path(temp)
                fixture(out, actor=actor)
                with self.assertRaisesRegex(ValueError, error):
                    verify_run(out)
        with tempfile.TemporaryDirectory() as temp:
            out = Path(temp)
            fixture(out)
            with (patch("verify_multihost_tls_loaded.read_evidence", return_value=b"{\"timeline\":{}}"),
                  self.assertRaisesRegex(ValueError, "changed after receipt and session verification")):
                verify_run(out)

    def test_cli_prints_verified_json(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            fixture(directory)
            tool = Path(__file__).with_name("verify_multihost_tls_loaded.py")
            result = subprocess.run([sys.executable, "-B", str(tool), str(directory)], capture_output=True, text=True, timeout=5)
            self.assertEqual((result.returncode, result.stderr), (0, ""))
            self.assertEqual(json.loads(result.stdout)["status"], "verified")


if __name__ == "__main__":
    unittest.main()
