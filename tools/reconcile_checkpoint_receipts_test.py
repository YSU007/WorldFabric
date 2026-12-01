from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from reconcile_checkpoint_receipts import MAX_INPUT_BYTES, MAX_UINT64, read_json, reconcile


def found(entity, command_id, revision, outcome="applied"):
    row = {"entity": entity, "id": command_id, "found": True, "revision": revision,
           "digest": "a0" * 32, "outcome": outcome}
    if outcome != "legacy":
        row.update(owner="west", epoch=2, version=11, view_version=10)
    return row


def missing(row):
    return {"entity": row["entity"], "id": row["id"], "found": False}


def reports():
    checkpoint = {"hash": 235929, "revision": 50, "totalKey": 20, "totalSize": 28672}
    applied = found(3, "move", 40)
    skipped = found(4, "timer:arrive", 47, "skipped")
    legacy = found(7, "move", 50, "legacy")
    post_cut = found(MAX_UINT64, "command:补偿", 60)
    post_cut_earlier = found(7, "command:new", 52)
    scope = {"world": "world", "space": "space"}
    source = dict(scope, cluster_id=str(MAX_UINT64), snapshot_revision=65,
                  receipts=[applied, legacy, post_cut, post_cut_earlier, skipped])
    restored = dict(scope, cluster_id="42", snapshot_revision=1_000_050,
                    receipts=[skipped, missing(post_cut), legacy, missing(post_cut_earlier), applied])
    return checkpoint, source, deepcopy(restored)


class CheckpointReceiptTests(unittest.TestCase):
    def test_bumped_restore_uses_only_saved_revision_as_cut(self):
        checkpoint, source, restored = reports()
        result = reconcile(checkpoint, source, restored)
        self.assertEqual(result, {
            "status": "verified", "world": "world", "space": "space", "checkpoint_revision": 50,
            "source_cluster_id": str(MAX_UINT64), "restored_cluster_id": "42",
            "acknowledged_before_restore": 5, "retained": 3, "missing_after_cut": 2,
            "post_cut_receipts": [
                {"entity": 7, "id": "command:new", "revision": 52},
                {"entity": MAX_UINT64, "id": "command:补偿", "revision": 60},
            ],
            "evidence_scope": "selected_receipts",
        })
        self.assertEqual(result["acknowledged_before_restore"], result["retained"] + result["missing_after_cut"])
        checkpoint_bump_omitted = dict(restored, snapshot_revision=checkpoint["revision"])
        self.assertEqual(reconcile(checkpoint, source, checkpoint_bump_omitted), result)

    def test_rejects_unexpected_receipt_persistence_after_cut(self):
        checkpoint, source, restored = reports()
        restored["receipts"][1] = deepcopy(source["receipts"][2])
        with self.assertRaisesRegex(ValueError, "post-cut receipt is present"):
            reconcile(checkpoint, source, restored)

    def test_rejects_missing_or_changed_pre_cut_receipts(self):
        for field, value in (
            ("found", False), ("digest", "b0" * 32), ("outcome", "skipped"), ("owner", "east"),
            ("epoch", 3), ("version", 12), ("view_version", 11), ("revision", 45),
        ):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "checkpoint receipt is missing or changed"):
                checkpoint, source, restored = reports()
                prior = restored["receipts"][-1]
                restored["receipts"][-1] = missing(prior) if field == "found" else {**prior, field: value}
                reconcile(checkpoint, source, restored)

    def test_rejects_missing_source_and_changed_key_selection(self):
        checkpoint, source, restored = reports()
        source["receipts"][0] = missing(source["receipts"][0])
        with self.assertRaisesRegex(ValueError, "source receipt is missing"):
            reconcile(checkpoint, source, restored)
        for field, value in (("id", "different"), ("entity", 24)):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "key selections differ"):
                checkpoint, source, restored = reports()
                restored["receipts"][-1][field] = value
                reconcile(checkpoint, source, restored)

    def test_checks_cluster_world_space_and_capture_horizon(self):
        for field, value, message in (
            ("cluster_id", str(MAX_UINT64), "distinct clusters"),
            ("cluster_id", "00", "invalid scope"),
            ("cluster_id", str(MAX_UINT64 + 1), "invalid scope"),
            ("cluster_id", 42, "invalid scope"),
            ("world", "other-world", "same world and space"),
            ("space", "other-space", "same world and space"),
            ("snapshot_revision", 49, "precedes the saved checkpoint"),
            ("snapshot_revision", True, "invalid scope"),
        ):
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, message):
                checkpoint, source, restored = reports()
                reconcile(checkpoint, source, {**restored, field: value})
        checkpoint, source, restored = reports()
        with self.assertRaisesRegex(ValueError, "source receipt report precedes"):
            reconcile(checkpoint, {**source, "snapshot_revision": 49}, restored)
        with self.assertRaisesRegex(ValueError, "source receipt report has invalid receipt"):
            reconcile(checkpoint, {**source, "snapshot_revision": 55}, restored)

    def test_accepts_optional_serving_member_without_changing_reconciliation(self):
        checkpoint, source, restored = reports()
        expected = reconcile(checkpoint, source, restored)
        source["member_id"] = str(MAX_UINT64)
        self.assertEqual(reconcile(checkpoint, source, restored), expected)
        restored["member_id"] = "17"
        self.assertEqual(reconcile(checkpoint, source, restored), expected)
        for invalid in (None, 17, False, "", "0", "01", "-1", str(MAX_UINT64 + 1)):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "invalid scope"):
                reconcile(checkpoint, source, {**restored, "member_id": invalid})
        with self.assertRaisesRegex(ValueError, "invalid scope"):
            reconcile(checkpoint, source, {**restored, "extra": "17"})

    def test_checks_receipt_schema_and_unique_nonempty_bounded_selection(self):
        for field, value in (
            ("id", ""), ("id", "三" * 86), ("id", "\udfff"), ("entity", True), ("entity", MAX_UINT64 + 1),
            ("found", 1), ("digest", "AB" * 32), ("revision", 0), ("outcome", None),
            ("owner", ""), ("epoch", True), ("version", 0), ("view_version", 12),
        ):
            with self.subTest(field=field, value=value), self.assertRaisesRegex(ValueError, "invalid receipt"):
                checkpoint, source, restored = reports()
                source["receipts"][0][field] = value
                reconcile(checkpoint, source, restored)
        for index, extra in ((1, {"revision": 52}), (2, {"owner": "west"})):
            with self.subTest(index=index), self.assertRaisesRegex(ValueError, "invalid receipt"):
                checkpoint, source, restored = reports()
                restored["receipts"][index].update(extra)
                reconcile(checkpoint, source, restored)
        for label in ("source", "restored"):
            checkpoint, source, restored = reports()
            selected = source if label == "source" else restored
            selected["receipts"].append(deepcopy(selected["receipts"][0]))
            with self.subTest(label=label), self.assertRaisesRegex(ValueError, f"{label} receipt report repeats"):
                reconcile(checkpoint, source, restored)
        for rows in ([], [found(i, "a", 1) for i in range(1, 18)]):
            checkpoint, source, restored = reports()
            with self.subTest(count=len(rows)), self.assertRaisesRegex(ValueError, "invalid scope.*selection"):
                reconcile(checkpoint, {**source, "receipts": rows}, restored)

    def test_requires_native_integer_checkpoint_revision(self):
        _, source, restored = reports()
        for checkpoint in ({"revision": True}, {"revision": 50.0}, {"revision": "50"}, {"revision": 0}, {}, []):
            with self.subTest(checkpoint=checkpoint), self.assertRaisesRegex(ValueError, "positive etcdutl revision"):
                reconcile(checkpoint, source, restored)

    def test_files_are_local_regular_bounded_and_valid_json(self):
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root)
            for path in (directory, directory / "fifo"):
                if path.name == "fifo":
                    os.mkfifo(path)
                with self.subTest(path=path), self.assertRaisesRegex(ValueError, "regular file"):
                    read_json(path, "input")
            data = directory / "data.json"
            data.write_bytes(b" " * (MAX_INPUT_BYTES + 1))
            with self.assertRaisesRegex(ValueError, "size limit"):
                read_json(data, "input")
            for blob in (b'{"revision":50,"revision":100}', b'[NaN]', b'{"revision":', b'\xff'):
                with self.subTest(blob=blob), self.assertRaisesRegex(ValueError, "valid UTF-8 JSON with unique fields"):
                    data.write_bytes(blob)
                    read_json(data, "input")

    def test_cli_prints_only_verified_report_and_exits_nonzero_for_bad_evidence(self):
        checkpoint, source, restored = reports()
        with tempfile.TemporaryDirectory() as root:
            paths = [Path(root) / (name + ".json") for name in ("checkpoint", "source", "restored")]
            for path, report in zip(paths, (checkpoint, source, restored), strict=True):
                path.write_text(json.dumps(report), encoding="utf-8")
            script = Path(__file__).with_name("reconcile_checkpoint_receipts.py")
            argv = [sys.executable, "-B", str(script), *map(str, paths)]
            success = subprocess.run(argv, capture_output=True, text=True, timeout=5)
            self.assertEqual((success.returncode, success.stderr), (0, ""))
            self.assertEqual(json.loads(success.stdout), reconcile(checkpoint, source, restored))
            paths[-1].write_text(json.dumps(source), encoding="utf-8")
            failure = subprocess.run(argv, capture_output=True, text=True, timeout=5)
            self.assertEqual((failure.returncode, failure.stdout), (1, ""))
            self.assertIn("distinct clusters", failure.stderr)


if __name__ == "__main__":
    unittest.main()
