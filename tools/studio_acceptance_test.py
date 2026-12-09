import contextlib
import io
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from studio_acceptance import (
    acceptance_report, interactive_evidence_sections, live_world_report, main, verify_interactive_artifacts,
)


class StudioAcceptanceTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        docs = Path(__file__).resolve().parents[1] / "docs" / "studio"
        for file in ("COMPLETION_GOAL.md", "acceptance-matrix.md", "verification-evidence.md"):
            shutil.copyfile(docs / file, self.root / file)
        self.matrix = self.root / "acceptance-matrix.md"

    def test_progress_uses_checklist_and_distinguishes_implementation(self):
        rows = self.matrix.read_text(encoding="utf-8").splitlines()
        selected = next(i for i, row in enumerate(rows) if row.startswith("| CHK-P0-01 |"))
        original = rows[selected].rstrip(" |").rsplit(" | ", 1)[0]
        rows[selected] = original + " | Partial |"
        self.matrix.write_text("\n".join(rows) + "\n", encoding="utf-8")
        before = acceptance_report(self.root)

        rows[selected] = original + " | Implemented |"
        self.matrix.write_text("\n".join(rows) + "\n", encoding="utf-8")
        after = acceptance_report(self.root)
        self.assertEqual(before["verificationPercent"], after["verificationPercent"])
        self.assertEqual(before["requirementVerificationPercent"], after["requirementVerificationPercent"])
        self.assertGreater(after["checklist"]["Implemented"], before["checklist"]["Implemented"])
        self.assertNotEqual(before["implementationPercent"], after["implementationPercent"])

    def test_detailed_verification_progress_is_independent_of_checklist(self):
        rows = self.matrix.read_text(encoding="utf-8").splitlines()
        selected = next(i for i, row in enumerate(rows) if not row.startswith("| CHK-") and row.endswith(" | Verified |"))
        before = acceptance_report(self.root)
        rows[selected] = rows[selected].removesuffix(" | Verified |") + " | Partial |"
        self.matrix.write_text("\n".join(rows) + "\n", encoding="utf-8")
        after = acceptance_report(self.root)
        self.assertEqual(before["verificationPercent"], after["verificationPercent"])
        self.assertNotEqual(before["requirementVerificationPercent"], after["requirementVerificationPercent"])
        self.assertEqual(before["requirementRows"], after["requirementRows"])

    def test_missing_checklist_row_is_rejected(self):
        rows = self.matrix.read_text(encoding="utf-8").splitlines()
        rows = [row for row in rows if not row.startswith("| CHK-P0-01 |")]
        self.matrix.write_text("\n".join(rows) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "missing checklist entries: CHK-P0-01"):
            acceptance_report(self.root)

    def test_missing_table_requirement_is_rejected(self):
        rows = self.matrix.read_text(encoding="utf-8").splitlines()
        removed = next(row for row in rows if row.startswith("| PERF-12.3.07 |"))
        self.matrix.write_text("\n".join(row for row in rows if row != removed) + "\n", encoding="utf-8")
        anchor = removed.split("#L", 1)[1].split(")", 1)[0]
        with self.assertRaisesRegex(ValueError, f"missing structured requirement anchors at contract lines {anchor}"):
            acceptance_report(self.root)

    def test_missing_normative_prose_requirement_is_rejected(self):
        rows = self.matrix.read_text(encoding="utf-8").splitlines()
        removed = next(row for row in rows if row.startswith("| EVM-20.01 |"))
        self.matrix.write_text("\n".join(row for row in rows if row != removed) + "\n", encoding="utf-8")
        anchor = removed.split("#L", 1)[1].split(")", 1)[0]
        with self.assertRaisesRegex(ValueError, f"missing structured requirement anchors at contract lines {anchor}"):
            acceptance_report(self.root)

    def test_changed_granular_requirement_is_rejected(self):
        rows = self.matrix.read_text(encoding="utf-8").splitlines()
        selected = next(i for i, row in enumerate(rows) if row.startswith("| EVENT-7.2.02 |"))
        rows[selected] = rows[selected].replace("Entity Lifecycle。", "部分实体。")
        self.matrix.write_text("\n".join(rows) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "requirement text has drifted for EVENT-7.2.02"):
            acceptance_report(self.root)

    def test_unresolved_evidence_section_is_rejected(self):
        text = self.matrix.read_text(encoding="utf-8")
        source = "verification-evidence.md#v260-真实存储文件与有效占用"
        self.assertIn(source, text)
        self.matrix.write_text(text.replace(source, "verification-evidence.md#v260-unrecorded-run", 1), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unresolved evidence anchor .*: #v260-unrecorded-run"):
            acceptance_report(self.root)

    def test_unresolved_evidence_index_section_is_rejected(self):
        index = self.root / "verification-evidence.md"
        text = index.read_text(encoding="utf-8")
        source = "(#v260-真实存储文件与有效占用)"
        self.assertIn(source, text)
        index.write_text(text.replace(source, "(#v260-unrecorded-run)", 1), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unresolved evidence anchor for V260: #v260-unrecorded-run"):
            acceptance_report(self.root)

    def test_unresolved_verified_evidence_returns_failure(self):
        rows = self.matrix.read_text(encoding="utf-8").splitlines()
        selected = next(i for i, row in enumerate(rows) if row.startswith("| CHK-") and row.endswith(" | Verified |"))
        columns = rows[selected].split(" | ")
        columns[7] = "V99999999"
        rows[selected] = " | ".join(columns)
        self.matrix.write_text("\n".join(rows) + "\n", encoding="utf-8")
        with patch("sys.argv", ["studio_acceptance.py", "--docs", str(self.root)]):
            with contextlib.redirect_stderr(io.StringIO()) as errors:
                self.assertEqual(1, main())
        self.assertIn("incomplete verification evidence", errors.getvalue())


class InteractiveAcceptanceTest(unittest.TestCase):
    def test_duplicate_evidence_identifiers_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate interactive evidence section: E100"):
            interactive_evidence_sections("## E100 first\nResult\n## E100 second\nOther result")

    def test_archived_artifact_integrity(self):
        temporary = Path(self.enterContext(tempfile.TemporaryDirectory()))
        docs = Path(__file__).resolve().parents[1] / "docs" / "studio"
        directory = temporary / "interactive-world-observation"
        shutil.copytree(docs / directory.name, directory)
        self.assertGreater(verify_interactive_artifacts(temporary), 0)
        manifest = directory / "evidence-manifest.json"
        data = json.loads(manifest.read_text(encoding="utf-8"))
        first = data["artifacts"][0]
        artifact = directory / "evidence" / first["file"]
        payload = artifact.read_bytes()
        artifact.write_bytes(payload + b"x")
        with self.assertRaisesRegex(ValueError, "artifact hash mismatch"):
            verify_interactive_artifacts(temporary)
        artifact.write_bytes(payload)
        first["file"] = "../verification-evidence.md"
        manifest.write_text(json.dumps(data), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "invalid or duplicate.*name"):
            verify_interactive_artifacts(temporary)

    def test_requires_contract_anchors_and_resolvable_evidence(self):
        temporary = Path(self.enterContext(tempfile.TemporaryDirectory()))
        docs = Path(__file__).resolve().parents[1] / "docs" / "studio"
        (temporary / "goals").mkdir()
        contract = "goals/interactive-world-observation.md"
        shutil.copyfile(docs / contract, temporary / contract)
        subdir = "interactive-world-observation"
        shutil.copytree(docs / subdir, temporary / subdir)
        matrix = temporary / subdir / "acceptance-matrix.md"
        report = acceptance_report(temporary, interactive=True)
        self.assertGreater(report["requirementRows"], report["checklistTotal"])
        self.assertGreater(report["checklist"]["Verified"], 0)

        rows = matrix.read_text(encoding="utf-8").splitlines()
        first = next(i for i, line in enumerate(rows) if line.startswith("| REQ-"))
        matrix.write_text("\n".join(line for i, line in enumerate(rows) if i != first) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "missing structured requirement anchors"):
            acceptance_report(temporary, interactive=True)

        first_verified = next(i for i, line in enumerate(rows) if line.endswith(" | Verified |"))
        columns = rows[first_verified].split(" | ")
        columns[7] = "E999999"
        rows[first_verified] = " | ".join(columns)
        matrix.write_text("\n".join(rows) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "incomplete verification evidence"):
            acceptance_report(temporary, interactive=True)


class LiveWorldAcceptanceTest(unittest.TestCase):
    def test_checks_contract_and_verified_evidence(self):
        docs = Path(__file__).resolve().parents[1] / "docs" / "studio"
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / "goals").mkdir()
        shutil.copyfile(docs / "goals/live-world-sandbox.md", root / "goals/live-world-sandbox.md")
        target = root / "live-world-sandbox"
        target.mkdir()
        for name in ("acceptance-matrix.md", "verification-evidence.md"):
            shutil.copyfile(docs / "live-world-sandbox" / name, target / name)

        result = live_world_report(root)
        self.assertEqual(result["checklistTotal"], 96)
        self.assertGreater(result["checklist"]["Verified"], 0)

        matrix = target / "acceptance-matrix.md"
        lines = matrix.read_text(encoding="utf-8").splitlines()
        row = next(i for i, line in enumerate(lines) if line.startswith("| LIVE-SESSION-001 |"))
        columns = lines[row].split("|")
        columns[8] = " LIVE-999 "
        lines[row] = "|".join(columns)
        matrix.write_text("\n".join(lines) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "incomplete Live World verification evidence"):
            live_world_report(root)


if __name__ == "__main__":
    unittest.main()
