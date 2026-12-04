#!/usr/bin/env python3
"""Validate the Studio acceptance matrix and report checklist progress."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import argparse
import json
import re
import sys

COLUMNS = (
    "Requirement ID", "Requirement", "Priority", "Dependencies", "Implementation",
    "Test", "Verification Command", "Evidence", "Runtime Mode", "Limitations", "Status",
)
STATES = ("Pending", "In Progress", "Implemented", "Verified", "Partial", "Blocked", "Failed")
PRIORITIES = {"P0", "P1", "P2", "P3", "P4"}
PLACEHOLDERS = {"", "—", "待建立", "待采集", "待确定"}
ROW_ID = re.compile(r"[A-Z]+-[A-Za-z0-9.-]+")
SOURCE = re.compile(r"\s+\[契约\]\(COMPLETION_GOAL\.md(?:\?plain=1)?#L([1-9][0-9]*)\)$")
EVIDENCE_ID = re.compile(r"\bV[1-9][0-9]*\b")
EVIDENCE_HEADING = re.compile(r"^## (V[1-9][0-9]*\b.+)$")
EVIDENCE_LINK = re.compile(r"\]\(verification-evidence\.md#([^\s)]+)\)")
EVIDENCE_INDEX_LINK = re.compile(r"\]\(#(v[1-9][0-9]*-[^\s)]+)\)")
NORMATIVE = re.compile(r"必须|不得|禁止|应当|应该|只允许|至少|优先")
LIST_ITEM = re.compile(r"^(?:- (?:\[[xX ]\] )?|[1-9][0-9]*\. )(.+)$")
SECTION = re.compile(r"^#{1,2} ([0-9]+(?:\.[0-9]+)?)\.?(?: |$)")
TABLE_SEPARATOR = re.compile(r":?-{3,}:?")


def cells(line):
    """Read a Markdown table row and preserve escaped pipes in cell content."""
    return [cell.strip().replace(r"\|", "|") for cell in re.split(r"(?<!\\)\|", line)[1:-1]]


def checklist(contract):
    """Derive the checklist IDs and source anchors from section 20."""
    active = False
    priority = None
    counts = Counter()
    entries = {}
    for line_no, line in enumerate(contract, 1):
        if line.startswith("# "):
            active = line.startswith("# 20. ")
        if not active:
            continue
        group = re.match(r"^## (P[0-4])\b", line)
        if group:
            priority = group[1]
        requirement = re.match(r"^- \[[xX ]\] (.+)$", line)
        if requirement:
            if priority is None:
                raise ValueError(f"contract checklist without priority at line {line_no}")
            counts[priority] += 1
            entries[f"CHK-{priority}-{counts[priority]:02d}"] = (line_no, requirement[1])
    if not entries:
        raise ValueError("contract section 20 contains no checklist")
    return entries


def requirement_text(line):
    if list_item := LIST_ITEM.fullmatch(line):
        return list_item[1]
    if line.startswith("|"):
        return " / ".join(cells(line))
    if line.startswith("**") and line.endswith("**"):
        return line[2:-2]
    return line


def structured_requirements(contract):
    """Locate listed requirements, normative prose, and contract tables."""
    section = None
    in_code = False
    table_body = False
    required = set()
    for line_no, raw in enumerate(contract, 1):
        line = raw.strip()
        if line.startswith("```"):
            in_code = not in_code
            table_body = False
            continue
        if in_code:
            continue
        if heading := SECTION.match(line):
            section = heading[1]
        if not line.startswith("|"):
            table_body = False
            # Section 4.1 states that its lists are a prior, provisional baseline.
            if LIST_ITEM.fullmatch(line):
                if section != "4.1":
                    required.add(line_no)
            elif not line.startswith("#") and line.endswith("。") and NORMATIVE.search(line):
                required.add(line_no)
        elif section in {"2.3", "12.3", "23"} and len(columns := cells(line)) == 2:
            if all(TABLE_SEPARATOR.fullmatch(value) for value in columns):
                table_body = True
            elif table_body:
                required.add(line_no)
    return required

def acceptance_report(directory):
    contract = (directory / "COMPLETION_GOAL.md").read_text(encoding="utf-8").splitlines()
    matrix = (directory / "acceptance-matrix.md").read_text(encoding="utf-8").splitlines()
    evidence = (directory / "verification-evidence.md").read_text(encoding="utf-8").splitlines()
    expected = checklist(contract)
    evidence_anchors = {
        re.sub(r"[^\w -]", "", heading[1].lower()).replace(" ", "-")
        for line in evidence if (heading := EVIDENCE_HEADING.fullmatch(line))
    }
    citations = set()
    for line in evidence:
        if not line.startswith("|"):
            continue
        values = cells(line)
        if values and EVIDENCE_ID.fullmatch(values[0]):
            if len(values) != 3 or not all(values) or values[0] in citations:
                raise ValueError(f"invalid evidence index entry: {line}")
            for anchor in EVIDENCE_INDEX_LINK.findall(line):
                if anchor not in evidence_anchors:
                    raise ValueError(f"unresolved evidence anchor for {values[0]}: #{anchor}")
            citations.add(values[0])

    ids, anchors = set(), set()
    statuses = Counter()
    counts = Counter()
    for line_no, line in enumerate(matrix, 1):
        if not line.startswith("|"):
            continue
        values = cells(line)
        if values == list(COLUMNS) or all(value == "---" for value in values):
            continue
        if len(values) != len(COLUMNS) or not all(values):
            raise ValueError(f"invalid matrix columns at line {line_no}")
        req = dict(zip(COLUMNS, values))
        ident, state = req["Requirement ID"], req["Status"]
        if not ROW_ID.fullmatch(ident) or ident in ids or state not in STATES or req["Priority"] not in PRIORITIES:
            raise ValueError(f"invalid or duplicate matrix row {ident} at line {line_no}")
        ids.add(ident)
        source = SOURCE.search(req["Requirement"])
        if not source or int(source[1]) > len(contract) or not contract[int(source[1]) - 1].strip():
            raise ValueError(f"invalid contract anchor for {ident}")
        contract_line = int(source[1])
        if ident not in expected and req["Requirement"][:source.start()] != requirement_text(contract[contract_line - 1].strip()):
            raise ValueError(f"requirement text has drifted for {ident} at contract line {contract_line}")
        if contract_line in anchors:
            raise ValueError(f"duplicate contract anchor at {ident}")
        anchors.add(contract_line)
        for anchor in EVIDENCE_LINK.findall(req["Verification Command"] + " " + req["Evidence"]):
            if anchor not in evidence_anchors:
                raise ValueError(f"unresolved evidence anchor for {ident}: #{anchor}")
        if state == "Verified":
            fields = ("Implementation", "Test", "Verification Command", "Evidence", "Runtime Mode", "Limitations")
            refs = set(EVIDENCE_ID.findall(req["Evidence"]))
            if any(req[key] in PLACEHOLDERS for key in fields) or not refs or refs - citations:
                raise ValueError(f"incomplete verification evidence for {ident}")
        statuses[state] += 1
        if ident.startswith("CHK-"):
            if expected.get(ident) != (contract_line, req["Requirement"][:source.start()]):
                raise ValueError(f"checklist text or source anchor has drifted for {ident}")
            if ident.split("-")[1] != req["Priority"]:
                raise ValueError(f"checklist priority does not match {ident}")
            counts[state] += 1

    missing = expected.keys() - ids
    if missing:
        raise ValueError(f"missing checklist entries: {', '.join(sorted(missing))}")
    uncovered = structured_requirements(contract) - anchors
    if uncovered:
        lines = ", ".join(str(line) for line in sorted(uncovered))
        raise ValueError(f"missing structured requirement anchors at contract lines {lines}")
    total = len(expected)
    completed = counts["Implemented"] + counts["Verified"]
    return {
        "checklist": {state: counts[state] for state in STATES},
        "checklistTotal": total,
        "implementationPercent": f"{Decimal(completed) * 100 / total:.2f}",
        "verificationPercent": f"{Decimal(counts['Verified']) * 100 / total:.2f}",
        "requirementRows": len(ids),
        "requirementVerificationPercent": f"{Decimal(statuses['Verified']) * 100 / len(ids):.2f}",
        "requirementStatuses": {state: statuses[state] for state in STATES},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docs", type=Path, default=Path(__file__).resolve().parents[1] / "docs" / "studio")
    args = parser.parse_args()
    try:
        print(json.dumps(acceptance_report(args.docs), sort_keys=True))
        return 0
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
