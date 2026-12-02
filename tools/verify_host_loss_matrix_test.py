from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from shutil import which
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import verify_host_loss_matrix as matrix


class HostLossMatrixTests(unittest.TestCase):
    def test_rotation_requires_all_domains_and_consistent_layout(self):
        with TemporaryDirectory() as temporary:
            roots = {name: Path(temporary) / name for name in ("a", "b", "c")}
            results = {}
            inputs = []
            permit_name = "gateway-fault/fault-permit.json"
            permit_at = "2026-12-02T10:00:01.750000+00:00"

            def capture(root, name, value):
                raw = json.dumps(value).encode()
                (root / name).write_bytes(raw)
                return matrix.digest(raw)

            for name, root in roots.items():
                (root / "gateway-fault").mkdir(parents=True)
                topology = {"domains": {"a": 1, "b": 2, "c": 3}, "world": name}
                mesh = {"assignments": [{"cell": "west", "node": "west"}], "standby": []}
                (root / "topology.json").write_text(json.dumps(topology))
                (root / "mesh.json").write_text(json.dumps(mesh))
                report = {
                    "finished_at": "2026-12-02T10:00:03+00:00",
                    "target_workers_tcp_armed": {
                        "primary": {"observed_at": "2026-12-02T10:00:01.250000+00:00"},
                        "spare": {"observed_at": "2026-12-02T10:00:01.500000+00:00"},
                    },
                    "target_roles_tcp_at_fault": {
                        "samples": {"gateway": {"observed_at": "2026-12-02T10:00:02+00:00"}},
                    },
                }
                armed = {"recorded_at": "2026-12-02T10:00:01+00:00"}
                files = {"host-loss.json": report, "quorum-armed.json": armed,
                         permit_name: {"nonce": name, "permit_recorded_at": permit_at}}
                digests = {filename: capture(root, filename, value) for filename, value in files.items()}
                results[root] = {"failed_domain": name, "sha256": digests}
                inputs.append((root, root / "topology.json", root / "mesh.json"))
            with patch.object(matrix, "verify_run", side_effect=lambda root, *_: results[root]):
                proof = matrix.verify_matrix(inputs)
                self.assertEqual(set(proof["rounds"]), matrix.DOMAINS)
                self.assertEqual(proof["physical_host_verification"], "not_observed")
                _, _, captures = matrix.load_rounds(inputs)
                self.assertEqual(captures["a"][0], datetime.fromisoformat(permit_at))

                first = roots["a"]
                original = (first / permit_name).read_bytes()
                (first / permit_name).write_bytes(original + b"\n")
                with self.assertRaisesRegex(ValueError, "capture bytes changed"):
                    matrix.verify_matrix(inputs)

                for invalid in ("2026-12-02T10:00:01.375000+00:00", "2026-12-02T10:00:02.125000+00:00"):
                    with self.subTest(invalid_permit=invalid):
                        results[first]["sha256"][permit_name] = capture(
                            first, permit_name, {"nonce": "a", "permit_recorded_at": invalid})
                        with self.assertRaises(ValueError):
                            matrix.verify_matrix(inputs)

                results[first]["sha256"][permit_name] = capture(first, permit_name, {"nonce": "a"})
                self.assertEqual(matrix.verify_matrix(inputs)["physical_host_verification"], "not_observed")
                _, _, captures = matrix.load_rounds(inputs)
                self.assertIsNone(captures["a"][0])

                with self.assertRaisesRegex(ValueError, "duplicate outage"):
                    matrix.verify_matrix([inputs[0], inputs[0], inputs[2]])
                second_digests = results[roots["b"]]["sha256"]
                second_permit = second_digests[permit_name]
                second_digests[permit_name] = results[first]["sha256"][permit_name]
                with self.assertRaisesRegex(ValueError, "reused a fault permit"):
                    matrix.verify_matrix(inputs)
                second_digests[permit_name] = second_permit
                changed_layout = {"domains": {"a": 5, "b": 2, "c": 3}, "world": "b"}
                (roots["b"] / "topology.json").write_text(json.dumps(changed_layout))
                with self.assertRaisesRegex(ValueError, "same role, address and Cell layout"):
                    matrix.verify_matrix(inputs)

    @unittest.skipUnless(which("ssh-keygen"), "requires OpenSSH signature commands")
    def test_facility_signature_binds_distinct_assets_events_and_source_records(self):
        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            key = root / "facility-key"
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(key)],
                           check=True, timeout=10)
            signers = root / "allowed_signers"
            signers.write_text("facility " + key.with_suffix(".pub").read_text())
            hosts, events, layout, rounds, captures, armed_at = {}, {}, {"domains": {}}, {}, {}, {}
            for index, name in enumerate("abc", 1):
                base = datetime(2026, 12, 2, 10, index, tzinfo=timezone.utc)
                host = {"asset_id": f"asset-{name}", "failure_domain": f"rack-{name}", "ipv4": f"192.0.2.{index}"}
                hosts[name] = host
                layout["domains"][name] = {"ipv4": host["ipv4"]}
                armed_at[name] = base + timedelta(seconds=1)
                captures[name] = tuple(base + timedelta(seconds=value) for value in (2, 4, 6))
                permit = matrix.digest(name.encode())
                rounds[name] = {"sha256": {"gateway-fault/fault-permit.json": permit}}
                source_record = f"synthetic facility event for {name}\n".encode()
                (root / f"{name}.log").write_bytes(source_record)
                events[name] = {"event_id": f"event-{name}", "asset_id": host["asset_id"], "action": "power_off",
                                "permit_sha256": permit, "record_sha256": matrix.digest(source_record),
                                "isolated_at": (base + timedelta(seconds=3)).isoformat(),
                                "restored_at": (base + timedelta(seconds=7)).isoformat()}
            manifest = root / "facility.json"
            signature = root / "facility.json.sig"

            def sign():
                manifest.write_text(json.dumps({"version": 1, "hosts": hosts, "rounds": events}))
                signature.unlink(missing_ok=True)
                subprocess.run(["ssh-keygen", "-q", "-Y", "sign", "-f", str(key),
                                "-n", matrix.FACILITY_NAMESPACE, str(manifest)], check=True, timeout=10)

            def verify(principal="facility", observed=None):
                return matrix.observe_facility(root, signers, principal, layout, rounds, captures if observed is None else observed)

            sign()
            self.assertEqual(verify()["events"], events)
            permit, unavailable, finished = captures["a"]
            legacy = {**captures, "a": (None, unavailable, finished)}
            with self.assertRaisesRegex(ValueError, "requires a UTC permit timestamp"):
                verify(observed=legacy)

            original = events["a"]["isolated_at"]
            premature = armed_at["a"] + timedelta(milliseconds=500)
            self.assertLess(premature, permit)
            events["a"]["isolated_at"] = premature.isoformat()
            sign()
            # The exact same authentic signature passed with the old quorum snapshot bound.
            old_bound = {**captures, "a": (armed_at["a"], unavailable, finished)}
            self.assertEqual(verify(observed=old_bound)["events"], events)
            with self.assertRaisesRegex(ValueError, "outage and write window"):
                verify()
            events["a"]["isolated_at"] = original
            sign()

            with self.assertRaisesRegex(ValueError, "configured principal"):
                verify("untrusted")
            manifest.write_text(manifest.read_text() + "\n")
            with self.assertRaisesRegex(ValueError, "signature"):
                verify()
            for record, field, value, reason in (
                (hosts["b"], "failure_domain", hosts["a"]["failure_domain"], "distinct failure_domain"),
                (events["a"], "permit_sha256", events["b"]["permit_sha256"], "original fault permit"),
                (events["a"], "restored_at", events["a"]["isolated_at"], "outage and write window"),
                (events["a"], "record_sha256", events["b"]["record_sha256"], "signed source record"),
            ):
                original = record[field]
                record[field] = value
                sign()
                with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                    verify()
                record[field] = original
            events["a"]["restored_at"] = events["b"]["restored_at"]
            sign()
            with self.assertRaisesRegex(ValueError, "isolation windows must not overlap"):
                verify()
