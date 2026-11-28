from contextlib import contextmanager
import io
import json
import os
from pathlib import Path
import tempfile
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from uuid import UUID

from remote_acceptance import (
    COUNTERS, AcceptanceHTTPStatus, StoreAudit, Worker, WorkerIdentityError, accept, configured,
    configure_store_audit, main, request, requested_workload, scan_mesh, validate_report, verify_addresses,
    verify_metrics_identity, witness,
)


HOST_ONE = "b97ab60e-cfa9-4f7a-a8ca-59edbded9813"
HOST_TWO = "54965805-3b9a-4259-831f-f96cbae1ba59"
SECOND = 10**9
TICK = 50 * 10**6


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
            "tick_interval": TICK,
        }))
        self.mesh.chmod(0o600)

    def options(self, output, **overrides):
        return SimpleNamespace(**{
            "local_smoke": False, "allow_plaintext": False, "output": output,
            "scenario": "mmo", "distribution": "cross-all", "entities": 48,
            "observers": 4, "movers": 3, "seed": 42, "batch_aoi": False, "parallelism": 1,
            "samples": None, "duration": "1s", "round_interval": None, "max_bot_start_lag_ms": None,
            "tick_sample_ms": 0, "min_worker_tick_hz": None, "bot": Path("bot"),
            "mesh": self.mesh, "timeout": 5, "worldctl": None, "store": None,
            "store_ca_file": None, "store_cert_file": None, "store_key_file": None,
        } | overrides)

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

    def test_sticky_configuration_is_offline_inspectable_but_execution_stops_before_writes(self):
        self.write_workers()
        mesh = {**json.loads(self.mesh.read_text()), "durable_sticky_ownership": True}
        self.mesh.write_text(json.dumps(mesh))
        args = ["remote_acceptance.py", "--manifest", str(self.manifest), "--mesh", str(self.mesh)]
        with (patch("sys.argv", args), patch("sys.stdout", new=io.StringIO()) as output,
              patch("remote_acceptance.OPENER.open", side_effect=AssertionError("unexpected HTTP"))):
            main()
        self.assertIn("offline", output.getvalue())
        mesh, ref, workers = configured(self.mesh, self.manifest, local=False)
        dest = Path(self.tmp.name) / "unsupported"
        with (patch("remote_acceptance.verify_addresses") as resolve, patch("remote_acceptance.run_bot") as bot,
              self.assertRaisesRegex(ValueError, "geometry-following witness")):
            accept(self.options(dest), mesh, ref, workers)
        resolve.assert_not_called()
        bot.assert_not_called()
        self.assertFalse(dest.exists())

    def test_live_sticky_layout_stops_preflight(self):
        self.write_workers()
        mesh, _, workers = configured(self.mesh, self.manifest, local=False)
        for assignment in mesh["assignments"]:
            assignment["bounds"] = {}
        discovery = json.dumps({"topology": {"durable_sticky_ownership": True}}).encode()
        with (patch("remote_acceptance.request", side_effect=[b"{}", b'{"Cell":"west"}', discovery]) as req,
              self.assertRaisesRegex(ValueError, "live sticky ownership")):
            scan_mesh(mesh, workers)
        self.assertEqual([call.args[1] for call in req.call_args_list],
                         ["/readyz", "/internal/v3/load", "/internal/v3/discover"])

    def witness_fixture(self):
        self.write_workers()
        mesh, _, workers = configured(self.mesh, self.manifest, local=False)
        west, east = workers
        mesh["assignments"][0]["bounds"] = {"Min": {"X": -4, "Y": -4}, "Max": {"X": 0, "Y": 4}}
        mesh["assignments"][1]["bounds"] = {"Min": {"X": 0, "Y": -4}, "Max": {"X": 4, "Y": 4}}
        op_id = "acceptance-" + UUID(int=10).hex
        receipt_id = "command:" + op_id
        old = {"entity": 23, "node": west.node, "cell": west.cell, "epoch": 3}
        new = {"entity": 23, "node": east.node, "cell": east.cell, "epoch": 4}
        before = dict(old, record_revision=20, version=7, view_version=5, deleted=False,
                      velocity={"X": 0, "Y": 0}, position={"X": -2, "Y": 0},
                      receipts=[{"id": receipt_id, "found": False}])
        after = dict(new, record_revision=26, version=8, view_version=6, deleted=False,
                     velocity={"X": 0, "Y": 0}, position={"X": 2, "Y": 0},
                     receipts=[{"id": receipt_id, "found": True, "outcome": "applied",
                                "owner": east.node, "epoch": 4, "revision": 25, "version": 8, "view_version": 6}])
        http = (old, new, [{"ID": 23, "Position": after["position"]}])
        audit = StoreAudit(Path(self.tmp.name) / "worldctl", {"https://192.0.2.3": ["192.0.2.3"]})
        return mesh, workers, op_id, audit, http, before, after

    def test_witness_binds_exact_store_reads_to_the_http_handoff(self):
        mesh, workers, op_id, audit, http, before, after = self.witness_fixture()
        audit = StoreAudit(audit.worldctl, audit.endpoints, ("-store-cert-file", "/cert.pem", "-store-key-file", "/key.pem"))
        receipt_id = "command:" + op_id
        source = workers[0]
        output = Path(self.tmp.name)
        events = []
        responses = dict(zip(("/v1/spawn", "/v2/command", "/v1/query"), http, strict=True))

        def serve(endpoint, path, token, value):
            self.assertEqual(endpoint, source.endpoint)
            self.assertEqual(token, mesh["client_token"])
            events.append(path)
            if path == "/v2/command":
                self.assertEqual(value, {"id": op_id, "command": {"Target": 23, "Kind": 1, "Vector": after["position"]}})
            return json.dumps(responses[path]).encode()

        def inspect(command, env, capture_output, timeout):
            self.assertEqual(command, [
                str(audit.worldctl), "inspect-operations", "-world", mesh["world"], "-space", mesh["space"],
                "-store", "https://192.0.2.3", "-entity", "23", "-operation", receipt_id, "-timeout", "5s",
                *audit.tls_args,
            ])
            self.assertTrue(capture_output)
            self.assertEqual(timeout, 7)
            self.assertFalse({key.lower() for key in env} & {"http_proxy", "https_proxy", "all_proxy", "no_proxy"})
            phase = "after" if "/v1/query" in events else "before"
            events.append(phase)
            return subprocess.CompletedProcess(command, 0, json.dumps(before if phase == "before" else after).encode())

        with (patch("remote_acceptance.uuid4", return_value=UUID(int=10)),
              patch("remote_acceptance.request", side_effect=serve),
              patch("remote_acceptance.subprocess.run", side_effect=inspect),
              patch.dict(os.environ, {"HTTPS_PROXY": "http://127.0.0.1:1", "http_proxy": "http://127.0.0.1:2"})):
            evidence = witness(mesh, workers, output, audit)
        self.assertEqual(events, ["/v1/spawn", "before", "/v2/command", "/v1/query", "after"])
        self.assertEqual(evidence["store_receipt"],
                         {"world": mesh["world"], "space": mesh["space"], "before": before, "after": after})
        self.assertEqual(json.loads((output / "witness.json").read_text()), evidence)

    def test_witness_rejects_inconsistent_store_evidence_and_keeps_previous_proof(self):
        mesh, workers, _, audit, http, before, after = self.witness_fixture()
        output = Path(self.tmp.name)
        ok_before = subprocess.CompletedProcess([], 0, json.dumps(before).encode())
        for name, row, message in [
            ("missed", {**after, "receipts": before["receipts"]}, "no matching applied"),
            ("wrong ID", {**after, "receipts": [{"id": "another", "found": False}]}, "exact witness receipt"),
            ("wrong entity", {**after, "entity": 24}, "live witness authority"),
            ("wrong owner", {**after, "node": workers[0].node}, "live witness authority"),
            ("wrong cell", {**after, "cell": workers[0].cell}, "live witness authority"),
            ("wrong epoch", {**after, "epoch": 5}, "live witness authority"),
            ("wrong position", {**after, "position": before["position"]}, "live witness authority"),
            ("skipped", {**after, "receipts": [{**after["receipts"][0], "outcome": "skipped"}]}, "no matching applied"),
            ("receipt stale", {**after, "receipts": [{**after["receipts"][0], "revision": 20}]}, "no matching applied"),
            ("record stale", {**after, "record_revision": 24}, "no matching applied"),
        ]:
            third_party = subprocess.CompletedProcess([], 0, json.dumps(row).encode())
            with (self.subTest(name=name), patch("remote_acceptance.uuid4", return_value=UUID(int=10)),
                  patch("remote_acceptance.request", side_effect=[json.dumps(item).encode() for item in http]),
                  patch("remote_acceptance.subprocess.run", side_effect=[ok_before, third_party]),
                  self.assertRaisesRegex(ValueError, message)):
                witness(mesh, workers, output, audit)
            evidence = json.loads((output / "witness.json").read_text())
            self.assertEqual(evidence["observed_from_source"], after["position"])
            self.assertEqual(evidence["store_receipt"]["before"], before)
            self.assertNotIn("after", evidence["store_receipt"])

    def test_witness_stops_before_command_when_receipt_already_exists(self):
        mesh, workers, op_id, audit, http, before, after = self.witness_fixture()
        output = Path(self.tmp.name)
        with (patch("remote_acceptance.uuid4", return_value=UUID(int=10)),
              patch("remote_acceptance.request", return_value=json.dumps(http[0]).encode()) as req,
              patch("remote_acceptance.subprocess.run", return_value=subprocess.CompletedProcess(
                  [], 0, json.dumps({**before, "receipts": after["receipts"]}).encode())),
              self.assertRaisesRegex(ValueError, "already exists")):
            witness(mesh, workers, output, audit)
        self.assertEqual(req.call_count, 1)
        evidence = json.loads((output / "witness.json").read_text())
        self.assertEqual(evidence["command_id"], op_id)
        self.assertNotIn("target_epoch", evidence)

    def test_store_origins_follow_the_scope_and_tls_policy(self):
        self.write_workers()
        _, _, workers = configured(self.mesh, self.manifest, local=False)
        exe = Path(self.tmp.name) / "worldctl"
        exe.touch()
        exe.chmod(0o700)
        output = Path(self.tmp.name) / "unused"
        self.assertIsNone(configure_store_audit(self.options(output), workers))
        cases = [
            ({"worldctl": exe}, "supplied together"),
            ({"store": "https://192.0.2.3"}, "supplied together"),
            ({"worldctl": output, "store": "https://192.0.2.3"}, "executable"),
            ({"worldctl": exe, "store": "http://192.0.2.3"}, "HTTPS is required"),
            ({"worldctl": exe, "store": "https://127.0.0.1"}, "non-loopback"),
            ({"worldctl": exe, "store": "https://192.0.2.3,https://192.0.2.3:443/"}, "distinct"),
            ({"worldctl": exe, "store": "https://a.invalid:443"}, "distinct"),
            ({"worldctl": exe, "store": "https://user:password@192.0.2.3"}, "without credentials"),
            ({"worldctl": exe, "store": "http://192.0.2.3", "local_smoke": True}, "literal loopback"),
        ]
        for options, error in cases:
            with self.subTest(options=options), self.assertRaisesRegex(ValueError, error):
                configure_store_audit(self.options(output, **options), workers)
        for origins, extra, expected in [
            ("https://192.0.2.3:443/", {}, {"https://192.0.2.3": ["192.0.2.3"]}),
            ("http://192.0.2.3:2379", {"allow_plaintext": True}, {"http://192.0.2.3:2379": ["192.0.2.3"]}),
            ("http://127.0.0.1:2379", {"local_smoke": True}, {"http://127.0.0.1:2379": ["127.0.0.1"]}),
        ]:
            args = self.options(output, worldctl=exe, store=origins, **extra)
            self.assertEqual(configure_store_audit(args, workers), StoreAudit(exe.resolve(), expected))

    def test_store_tls_args_only_apply_to_https_store_reads(self):
        self.write_workers()
        _, _, workers = configured(self.mesh, self.manifest, local=False)
        root = Path(self.tmp.name)
        worldctl, ca, cert, key = (root / filename for filename in ("worldctl", "store roots.pem", "approved.pem", "approved.key"))
        for file in (worldctl, ca, cert, key):
            file.touch(mode=0o700)
        args = self.options(root, worldctl=worldctl, store="https://192.0.2.3", store_ca_file=ca,
                            store_cert_file=cert, store_key_file=key)
        audit = configure_store_audit(args, workers)
        self.assertEqual(audit.tls_args, ("-store-ca-file", str(ca.resolve()), "-store-cert-file", str(cert.resolve()),
                                         "-store-key-file", str(key.resolve())))
        args.store_key_file = None
        with self.assertRaisesRegex(ValueError, "provide both"):
            configure_store_audit(args, workers)
        args.store_key_file = key
        args.store, args.allow_plaintext = "http://192.0.2.3", True
        with self.assertRaisesRegex(ValueError, "TLS options require HTTPS"):
            configure_store_audit(args, workers)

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
                args = self.options(output, local_smoke=True, tick_sample_ms=interval)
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
        args = self.options(output)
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
        args = self.options(output, tick_sample_ms=250, min_worker_tick_hz=threshold)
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
        handoff.assert_called_once_with(mesh, workers, output, None)
        result = json.loads((output / "acceptance.json").read_text())
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["witness"], seen)
        self.assertEqual(result["preflight"], result["postflight"])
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
        args = self.options(output, tick_sample_ms=250)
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

    def test_changed_final_preflight_retains_both_snapshots_and_the_witness(self):
        mesh, workers, _, audit, _, before, after = self.witness_fixture()
        output = Path(self.tmp.name) / "membership-changed"
        first = membership(workers)
        last = membership(workers)
        last["members"][1]["incarnation"] = "replacement"
        seen = {"entity": 23, "store_receipt": {"before": before, "after": after}}
        with (patch("remote_acceptance.configure_store_audit", return_value=audit),
              patch("remote_acceptance.verify_addresses", return_value={w.node: {} for w in workers}),
              patch("remote_acceptance.scan_mesh", side_effect=[first, last]),
              patch("remote_acceptance.sample_metrics", return_value=({}, [])),
              patch("remote_acceptance.run_bot", return_value=0),
              patch("remote_acceptance.validate_report", return_value={"rounds_completed": 3}),
              patch("remote_acceptance.witness", return_value=seen) as called,
              self.assertRaisesRegex(ValueError, "incarnation changed")):
            accept(self.options(output), mesh, "asset register", workers)
        called.assert_called_once_with(mesh, workers, output.resolve(), audit)
        result = json.loads((output / "acceptance.json").read_text())
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["preflight"], first)
        self.assertEqual(result["postflight"], last)
        self.assertEqual(result["witness"], seen)
        self.assertEqual(result["store_audit"]["resolved_origins"], audit.endpoints)

    def report(self, expected, completed, elapsed_ns):
        return {
            **expected, "backend": "mesh", "world_nodes": 2, "ingress_endpoints": 2,
            "rounds_completed": completed,
            "workload_started_unix_ns": 50 * SECOND,
            "workload_ended_unix_ns": 50 * SECOND + elapsed_ns,
            "setup": {"errors": 0},
            "workload": {
                "errors": 0, "elapsed_ns": elapsed_ns,
                "operations": {"input": {"attempts": expected["movers"] * completed},
                               "observe": {"attempts": expected["observers"] * completed}},
            },
        }

    def test_report_binds_requested_shape_and_real_operation_counts(self):
        output = Path(self.tmp.name)
        args = self.options(output, batch_aoi=True, parallelism=8)
        expected = requested_workload(args, json.loads(self.mesh.read_text()))
        path = output / "report.json"
        good = self.report(expected, 20, 960 * 10**6)
        path.write_text(json.dumps(good))
        self.assertEqual(validate_report(expected, [None, None], output, 0), good)
        for key, value in {
            "backend": "local", "world_nodes": 1, "ingress_endpoints": 1, "scenario": "slg",
            "distribution": "walk", "entities_requested": 47, "entities_spawned": 47,
            "observers": 1, "movers": 1, "seed": 7, "batch_aoi": False, "parallelism": 1,
            "balanced_crossing": True,
            "duration_requested_ns": 333 * 10**6, "rounds_requested": 1, "tick_interval_ns": 2 * TICK,
        }.items():
            with self.subTest(key=key):
                path.write_text(json.dumps({**good, key: value}))
                with self.assertRaisesRegex(ValueError, key):
                    validate_report(expected, [None, None], output, 0)
        for operation in ("observe", "input"):
            with self.subTest(operation=operation):
                report = self.report(expected, 20, 960 * 10**6)
                report["workload"]["operations"][operation]["attempts"] = 1
                path.write_text(json.dumps(report))
                with self.assertRaisesRegex(ValueError, operation + " attempts"):
                    validate_report(expected, [None, None], output, 0)

    def test_unpaced_timing_can_finish_last_round_early_or_overrun(self):
        output = Path(self.tmp.name)
        args = self.options(output)
        expected = requested_workload(args, json.loads(self.mesh.read_text()))
        path = output / "report.json"
        for completed, elapsed in ((20, 960 * 10**6), (2, 1050 * 10**6)):
            with self.subTest(completed=completed):
                report = self.report(expected, completed, elapsed)
                for key in ("batch_aoi", "balanced_crossing", "round_interval_ns"):
                    del report[key]  # Go omits zero-valued optional fields.
                path.write_text(json.dumps(report))
                self.assertEqual(validate_report(expected, [None, None], output, 0), report)
        path.write_text(json.dumps(self.report(expected, 2, 333 * 10**6)))
        with self.assertRaisesRegex(ValueError, "ended before"):
            validate_report(expected, [None, None], output, 0)

    def test_balanced_crossing_requires_matching_bot_report(self):
        output = Path(self.tmp.name)
        args = self.options(output, distribution="cross-all", balanced_crossing=True)
        expected = requested_workload(args, json.loads(self.mesh.read_text()))
        report = self.report(expected, 20, 960 * 10**6)
        path = output / "report.json"
        path.write_text(json.dumps(report))
        self.assertEqual(validate_report(expected, [None, None], output, 0), report)
        del report["balanced_crossing"]
        path.write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "balanced_crossing"):
            validate_report(expected, [None, None], output, 0)

    def test_slg_binds_camera_offers_and_allows_state_driven_march_counts(self):
        output = Path(self.tmp.name)
        args = self.options(output, scenario="slg", distribution="zoom", samples=3)
        expected = requested_workload(args, json.loads(self.mesh.read_text()))
        report = self.report(expected, 3, 100 * 10**6)
        report["workload"]["operations"] = {
            "camera_lod0": {"attempts": 4}, "camera_lod1": {"attempts": 4},
            "camera_lod2": {"attempts": 4}, "march": {"attempts": 3},
        }
        path = output / "report.json"
        path.write_text(json.dumps(report))
        self.assertEqual(validate_report(expected, [None, None], output, 0), report)
        report["workload"]["operations"]["camera_lod2"]["attempts"] = 3
        path.write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "camera attempts"):
            validate_report(expected, [None, None], output, 0)

    def test_explicit_schedule_preserves_missed_rounds_and_raw_failure(self):
        self.write_workers()
        mesh, reference, workers = configured(self.mesh, self.manifest, local=False)
        for status, gate_error in ((0, "Bot schedule gate failed"), (1, "bot exited with status 1"),
                                   (None, "bot exceeded the run timeout")):
            with self.subTest(status=status):
                output = Path(self.tmp.name) / f"fixed-{status}"
                args = self.options(output, duration="1.5s", round_interval="500ms", max_bot_start_lag_ms=200)
                expected = requested_workload(args, mesh)
                report = self.report(expected, 2, 1500 * 10**6)
                report["round_schedule"] = {"started": 2, "missed": 1, "interrupted": 0, "overran_slot": 0}
                report["cadence_lag_ns"] = {"max": 150 * 10**6}
                raw = json.dumps(report).encode()

                def bot(command, **kwargs):
                    self.assertEqual(command[command.index("-duration") + 1], "1500000000ns")
                    self.assertEqual(command[command.index("-round-interval") + 1], "500000000ns")
                    if status is None:
                        raise subprocess.TimeoutExpired(command, args.timeout, output=b"{", stderr=b"private-peer")
                    return subprocess.CompletedProcess(command, status, stdout=raw, stderr=b"private-peer")

                before = ({w.node: dict.fromkeys(COUNTERS, 0) for w in workers}, [])
                after = ({w.node: dict.fromkeys(COUNTERS, 10) for w in workers}, [])
                with (patch("remote_acceptance.verify_addresses", return_value={w.node: {} for w in workers}),
                      patch("remote_acceptance.scan_mesh", return_value=membership(workers)),
                      patch("remote_acceptance.sample_metrics", side_effect=[before, after]),
                      patch("remote_acceptance.subprocess.run", side_effect=bot),
                      patch("remote_acceptance.witness", return_value={"entity": 23}),
                      self.assertRaisesRegex(ValueError, gate_error)):
                    accept(args, mesh, reference, workers)
                evidence = json.loads((output / "acceptance.json").read_text())
                schedule = json.loads((output / "bot-schedule.json").read_text())
                self.assertEqual(evidence["status"], "failed")
                self.assertEqual(evidence["requested_workload"], expected)
                self.assertEqual(evidence["bot_schedule"]["failures"], schedule["failures"])
                self.assertEqual((output / "bot.log").read_bytes(), b"[REDACTED]")
                self.assertEqual((output / "report.json").read_bytes(), b"{" if status is None else raw)
                if status is not None:
                    self.assertEqual(schedule["missed"], 1)
                    self.assertEqual(schedule["input_attempts"], 6)
                    self.assertEqual(schedule["expected_input_attempts"], 9)
                else:
                    self.assertIn("bot report unavailable or malformed", schedule["failures"])
                if status == 0:
                    self.assertEqual(evidence["witness"], {"entity": 23})

    def test_request_exposes_http_status_without_error_body(self):
        endpoint, path = "http://127.0.0.1:1", "/readyz"
        response = HTTPError(endpoint + path, 503, "unavailable", {}, io.BytesIO(b"private-peer"))
        with patch("remote_acceptance.OPENER.open", side_effect=response):
            with self.assertRaises(AcceptanceHTTPStatus) as raised:
                request(endpoint, path)
        self.assertEqual(raised.exception.status, 503)
        self.assertEqual(str(raised.exception), endpoint + path + " returned HTTP 503")

    def test_request_retains_only_allowlisted_error_codes(self):
        endpoint, path = "http://127.0.0.1:1", "/v1/observe"
        for code, expected in (("resync_required", "resync_required"), ("private-peer", None)):
            with self.subTest(code=code):
                body = json.dumps({"code": code, "message": "private-message"}).encode()
                response = HTTPError(endpoint + path, 409, "conflict", {}, io.BytesIO(body))
                with patch("remote_acceptance.OPENER.open", side_effect=response):
                    with self.assertRaises(AcceptanceHTTPStatus) as raised:
                        request(endpoint, path, error_codes=("resync_required",))
                self.assertEqual(raised.exception.status, 409)
                self.assertEqual(raised.exception.code, expected)
                self.assertNotIn("private-", str(raised.exception))


if __name__ == "__main__":
    unittest.main()
