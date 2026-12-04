import contextlib
import io
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from studio_acceptance import acceptance_report, main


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


if __name__ == "__main__":
    unittest.main()
