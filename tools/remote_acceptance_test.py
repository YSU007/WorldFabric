from contextlib import contextmanager
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from remote_acceptance import (
    COUNTERS, Worker, WorkerIdentityError, accept, configured, main, scan_mesh, verify_addresses,
    verify_metrics_identity,
)


HOST_ONE = "b97ab60e-cfa9-4f7a-a8ca-59edbded9813"
HOST_TWO = "54965805-3b9a-4259-831f-f96cbae1ba59"


def worker(node, api, ops, host):
    return {"node": node, "endpoint": api, "ops": ops, "physical_host_id": host}


def identity(mesh, worker, incarnation="first"):
    return {"world": mesh["world"], "space": mesh["space"], "node": worker.node,
            "cell": worker.cell, "incarnation": incarnation}


def membership(workers):
    return {"topology_version": 1, "members": [
        {"node": worker.node, "cell": worker.cell, "incarnation": "first"} for worker in workers
    ]}


def metrics(fields, count):
    series = ",".join(f"{key}={json.dumps(value, ensure_ascii=False)}" for key, value in fields.items())
    samples = [f"dwe_world_worker_info{{{series}}} 1"] if fields else []
    samples.extend(f"{metric} {count}" for metric in COUNTERS)
    return ("\n".join(samples) + "\n").encode()


class RemoteAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.mesh = Path(self.tmp.name) / "mesh.json"
        self.manifest = Path(self.tmp.name) / "manifest.json"
        self.mesh.write_text(json.dumps({
            "world": "test", "space": "test", "secret": "private-peer", "client_token": "private-client",
            "assignments": [{"node": "a", "cell": "west"}, {"node": "b", "cell": "east"}],
        }))
        self.mesh.chmod(0o600)

    def write_workers(self, second_host=HOST_TWO):
        self.manifest.write_text(json.dumps({
            "inventory_reference": "physical asset register",
            "workers": [
                worker("a", "https://a.invalid", "https://a.invalid:8443", HOST_ONE),
                worker("b", "https://b.invalid", "https://b.invalid:8443", second_host),
            ],
        }))

    def test_default_validation_uses_no_network(self):
        self.write_workers()
        args = ["remote_acceptance.py", "--manifest", str(self.manifest), "--mesh", str(self.mesh)]
        for cadence in ([], ["--tick-sample-ms", "250", "--min-worker-tick-hz", "18"]):
            with (self.subTest(cadence=cadence),
                  patch("sys.argv", args + cadence), patch("sys.stdout", new=io.StringIO()) as output,
                  patch("remote_acceptance.socket.getaddrinfo", side_effect=AssertionError("unexpected DNS")),
                  patch("remote_acceptance.OPENER.open", side_effect=AssertionError("unexpected HTTP"))):
                main()
                self.assertIn("offline", output.getvalue())

    def test_duplicate_hardware_id_normalized(self):
        self.write_workers(HOST_ONE.upper())
        with self.assertRaisesRegex(ValueError, "repeated physical host"):
            configured(self.mesh, self.manifest, local=False)
        _, _, workers = configured(self.mesh, self.manifest, local=True)
        self.assertEqual(workers[0].host_id, workers[1].host_id)

    def test_remote_rejects_loopback_and_same_ip_aliases(self):
        endpoints = [
            Worker("a", "west", "https://192.0.2.1", "https://192.0.2.1:8443", HOST_ONE),
            Worker("b", "east", "https://[::ffff:c000:201]", "https://192.0.2.1:8444", HOST_TWO),
        ]
        with self.assertRaisesRegex(ValueError, "share a resolved address"):
            verify_addresses(endpoints, local=False, allow_plaintext=False)
        endpoints[1] = Worker("b", "east", "https://127.0.0.2", "https://127.0.0.2:8444", HOST_TWO)
        with self.assertRaisesRegex(ValueError, "non-loopback"):
            verify_addresses(endpoints, local=False, allow_plaintext=False)

    def test_live_cell_mismatch_stops_preflight(self):
        endpoints = [
            Worker("a", "west", "http://127.0.0.1:9001", "http://127.0.0.1:9101", HOST_ONE),
            Worker("b", "east", "http://127.0.0.1:9002", "http://127.0.0.1:9102", HOST_TWO),
        ]
        mesh = {
            "secret": "private-peer",
            "assignments": [{"node": w.node, "cell": w.cell, "bounds": {}} for w in endpoints],
        }
        with patch("remote_acceptance.request", side_effect=[b"{}", b'{"Cell":"east"}']) as request:
            with self.assertRaisesRegex(ValueError, "wrong Cell"):
                scan_mesh(mesh, endpoints)
        self.assertEqual([call.args[1] for call in request.call_args_list], ["/readyz", "/internal/v3/load"])

    def test_worker_identity_decodes_prometheus_and_rejects_invalid_labels(self):
        expected = {"world": 'realm"north\\route\n二', "space": "map", "node": "a",
                    "cell": "west", "incarnation": "first"}
        valid = r'dwe_world_worker_info{space="map",world="realm\"north\\route\n二",incarnation="first",node="a",cell="west"} 1'
        self.assertTrue(verify_metrics_identity(valid + "\n", expected, True))
        self.assertFalse(verify_metrics_identity("dwe_world_ticks_total 10\n", expected, False))
        for invalid in (valid.replace(r'\n', r'\q'), valid.replace('node="a"', 'cell="west"'),
                        valid.replace('space="map",', ''), valid + "\n" + valid):
            with self.subTest(invalid=invalid), self.assertRaises(WorkerIdentityError):
                verify_metrics_identity(invalid, expected, False)
        for key in expected:
            with self.subTest(key=key), self.assertRaisesRegex(WorkerIdentityError, "does not match"):
                verify_metrics_identity(valid, {**expected, key: "other"}, True)

    def test_same_host_wrong_worker_or_missing_identity_stops_before_workload(self):
        mesh = json.loads(self.mesh.read_text())
        workers = [Worker("a", "west", "http://127.0.0.1:9001", "http://127.0.0.1:9101", HOST_ONE),
                   Worker("b", "east", "http://127.0.0.1:9002", "http://127.0.0.1:9102", HOST_TWO)]
        expected = identity(mesh, workers[0])
        for case, fields, interval, message in (
            ("wrong-space", {**expected, "space": "silently-other-world"}, 0, "does not match"),
            ("no-identity", {}, 250, "missing Worker identity"),
        ):
            with self.subTest(case=case):
                output = Path(self.tmp.name) / case
                args = SimpleNamespace(local_smoke=True, allow_plaintext=False, output=output,
                                       parallelism=1, tick_sample_ms=interval, min_worker_tick_hz=None)
                with (patch("remote_acceptance.scan_mesh", return_value=membership(workers)),
                      patch("remote_acceptance.request", return_value=metrics(fields, 180)),
                      patch("remote_acceptance.run_bot") as workload):
                    with self.assertRaisesRegex(WorkerIdentityError, message):
                        accept(args, mesh, "fixture", workers)
                workload.assert_not_called()
                result = json.loads((output / "acceptance.json").read_text())
                self.assertEqual(result["status"], "failed")

    def test_legacy_metrics_without_cadence_are_explicitly_unverified(self):
        self.write_workers()
        mesh, reference, workers = configured(self.mesh, self.manifest, local=False)
        output = Path(self.tmp.name) / "legacy"
        args = SimpleNamespace(local_smoke=False, allow_plaintext=False, output=output,
                               parallelism=1, tick_sample_ms=0, min_worker_tick_hz=None)
        with (patch("remote_acceptance.verify_addresses", return_value={w.node: {} for w in workers}),
              patch("remote_acceptance.scan_mesh", return_value=membership(workers)),
              patch("remote_acceptance.request", side_effect=[metrics({}, count) for count in (0, 0, 5, 5)]),
              patch("remote_acceptance.run_bot", return_value=0),
              patch("remote_acceptance.validate_report", return_value={"rounds_completed": 3}),
              patch("remote_acceptance.witness", return_value={"entity": 23}),
              patch("sys.stdout", new=io.StringIO())):
            accept(args, mesh, reference, workers)
        result = json.loads((output / "acceptance.json").read_text())
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["metrics_identity"], {"required": False, "verified_before": [], "verified_after": []})

    def test_tick_gate_failure_preserves_cross_cell_evidence(self):
        self.write_workers()
        mesh, reference, workers = configured(self.mesh, self.manifest, local=False)
        output = Path(self.tmp.name).resolve() / "result"
        threshold = 18
        args = SimpleNamespace(local_smoke=False, allow_plaintext=False, output=output,
                               parallelism=1, tick_sample_ms=250, min_worker_tick_hz=threshold)
        one_second = 1_000_000_000
        start = 50 * one_second
        report = {
            "rounds_completed": 9,
            "workload_started_unix_ns": start,
            "workload_ended_unix_ns": start + 10 * one_second,
            "workload": {"elapsed_ns": 10 * one_second},
        }
        before = ({w.node: dict.fromkeys(COUNTERS, 0) for w in workers}, [w.node for w in workers])
        after = ({w.node: dict.fromkeys(COUNTERS, 180) for w in workers}, [w.node for w in workers])
        seen = {"entity": 23, "source_cell": "west", "target_cell": "east"}
        valid_sample = metrics(identity(mesh, workers[0]), 120)

        @contextmanager
        def sample(path, names, interval, fetch, describe_error):
            self.assertEqual(set(names), {"a", "b"})
            self.assertEqual(interval, 250)
            self.assertEqual(fetch("a"), valid_sample)
            self.assertEqual(describe_error(ValueError("private-peer")), "[REDACTED]")
            yield
            rows = []
            for name in names:
                for offset, count in ((0, 0), (1, 80), (9, 200 if name == "a" else 240), (10, 400)):
                    at = start + offset * one_second
                    rows.append({
                        "worker": name, "attempts": count, "failures": 0,
                        "started_unix_ns": at - 10, "ended_unix_ns": at + 10,
                        "started_monotonic_ns": at - 10, "ended_monotonic_ns": at + 10,
                    })
            path.write_text("".join(json.dumps(row) + "\n" for row in rows))

        with (patch("remote_acceptance.verify_addresses", return_value={w.node: {} for w in workers}),
              patch("remote_acceptance.scan_mesh", return_value=membership(workers)) as scan,
              patch("remote_acceptance.sample_metrics", side_effect=[before, after]) as snapshots,
              patch("remote_acceptance.request", return_value=valid_sample) as request,
              patch("remote_acceptance.collect_worker_ticks", side_effect=sample),
              patch("remote_acceptance.run_bot", return_value=0),
              patch("remote_acceptance.validate_report", return_value=report),
              patch("remote_acceptance.witness", return_value=seen) as handoff):
            with self.assertRaisesRegex(ValueError, "a: 15.000 successful Tick Hz below 18"):
                accept(args, mesh, reference, workers)
        scan.assert_called_with(mesh, workers)
        self.assertEqual(scan.call_count, 2)
        self.assertEqual([call.args[2] for call in snapshots.call_args_list], ["before", "after"])
        request.assert_called_once_with("https://a.invalid:8443", "/metrics", limit=2 << 20, timeout=1)
        handoff.assert_called_once_with(mesh, workers, output)
        result = json.loads((output / "acceptance.json").read_text())
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["witness"], seen)
        self.assertEqual(result["counter_deltas"], after[0])
        self.assertEqual(result["rounds_completed"], 9)
        self.assertEqual(result["worker_cadence"]["samples"], "worker-ticks.jsonl")
        cadence = json.loads((output / result["worker_cadence"]["summary"]).read_text())
        self.assertEqual(cadence["workers"]["a"]["success_hz"], 15)
        self.assertEqual(cadence["workers"]["b"]["success_hz"], 20)
        self.assertEqual(cadence["gate"], result["worker_cadence"]["gate"])
        self.assertEqual(len(cadence["gate"]["failures"]), 1)

    def test_cadence_without_threshold_rejects_wrong_incarnation_during_workload(self):
        self.write_workers()
        mesh, reference, workers = configured(self.mesh, self.manifest, local=False)
        output = Path(self.tmp.name) / "cadence"
        args = SimpleNamespace(local_smoke=False, allow_plaintext=False, output=output,
                               parallelism=1, tick_sample_ms=250, min_worker_tick_hz=None)
        before = ({w.node: dict.fromkeys(COUNTERS, 0) for w in workers}, [w.node for w in workers])
        after = ({w.node: dict.fromkeys(COUNTERS, 180) for w in workers}, [w.node for w in workers])

        @contextmanager
        def collect(path, names, interval, fetch, describe_error):
            with self.assertRaisesRegex(WorkerIdentityError, "does not match"):
                fetch("a")
            yield

        with (patch("remote_acceptance.verify_addresses", return_value={w.node: {} for w in workers}),
              patch("remote_acceptance.scan_mesh", return_value=membership(workers)),
              patch("remote_acceptance.sample_metrics", side_effect=[before, after]),
              patch("remote_acceptance.request", return_value=metrics(identity(mesh, workers[0], "second"), 180)),
              patch("remote_acceptance.collect_worker_ticks", side_effect=collect),
              patch("remote_acceptance.write_worker_cadence", return_value={"workers": {
                  w.node: {"status": "measured"} for w in workers}}),
              patch("remote_acceptance.run_bot", return_value=0),
              patch("remote_acceptance.validate_report", return_value={"rounds_completed": 3}),
              patch("remote_acceptance.witness", return_value={"entity": 23})):
            with self.assertRaisesRegex(WorkerIdentityError, "Worker cadence identity check failed"):
                accept(args, mesh, reference, workers)
        result = json.loads((output / "acceptance.json").read_text())
        self.assertEqual(result["status"], "failed")
        self.assertIn("a", result["worker_cadence"]["identity_errors"])
        self.assertEqual(result["witness"], {"entity": 23})


if __name__ == "__main__":
    unittest.main()
