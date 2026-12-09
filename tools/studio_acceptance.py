#!/usr/bin/env python3
"""Validate the Studio acceptance matrix and report checklist progress."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import argparse
import hashlib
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
INTERACTIVE_CONTRACT = "goals/interactive-world-observation.md"
INTERACTIVE_GROUPS = {
    "Interactive AOI": ("AOI", "P0"),
    "Hierarchical World Observation": ("LOD", "P0"),
    "Interaction and Keymap": ("INPUT", "P1"),
    "Engineering Acceptance": ("ENG", "P2"),
}
INTERACTIVE_SOURCE = re.compile(
    r"\s+\[契约\]\(\.\./goals/interactive-world-observation\.md(?:\?plain=1)?#L([1-9][0-9]*)\)$"
)
INTERACTIVE_EVIDENCE = re.compile(r"\bE[0-9]{2,}\b")

LIVE_WORLD_CONTRACT = "goals/live-world-sandbox.md"
LIVE_WORLD_GROUPS = {
    "23.1": "SESSION", "23.2": "PLAYER", "23.3": "LOD", "23.4": "TRACK",
    "23.5": "AOI", "23.6": "UX", "23.7": "VERIFY",
}
LIVE_WORLD_EVIDENCE = re.compile(r"\bLIVE-[0-9]{3}\b")


def live_world_checklist(contract):
    active = False
    group = None
    entries = {}
    counters = Counter()
    for number, line in enumerate(contract, 1):
        if line.startswith("# "):
            active = line.startswith("# 23. ")
        if not active:
            continue
        if heading := SECTION.match(line):
            group = LIVE_WORLD_GROUPS.get(heading[1])
        if requirement := re.match(r"^- \[[xX ]\] (.+)$", line):
            if group is None:
                raise ValueError(f"unknown Live World requirement group at contract line {number}")
            counters[group] += 1
            entries[f"LIVE-{group}-{counters[group]:03d}"] = (number, requirement[1])
    if not entries:
        raise ValueError("contract section 23 contains no Live World checklist")
    return entries


def live_world_report(directory):
    contract = (directory / LIVE_WORLD_CONTRACT).read_text(encoding="utf-8").splitlines()
    expected = live_world_checklist(contract)
    directory = directory / "live-world-sandbox"
    headings = re.findall(r"^## (LIVE-[0-9]{3}\b.+)$", (directory / "verification-evidence.md").read_text(encoding="utf-8"), flags=re.M)
    evidence = {heading.split()[0]: re.sub(r"[^\w -]", "", heading.lower()).replace(" ", "-") for heading in headings}
    if len(evidence) != len(headings):
        raise ValueError("duplicate Live World evidence ID")
    evidence_anchors = set(evidence.values())
    anchors = set()
    counts = Counter()
    for number, line in enumerate((directory / "acceptance-matrix.md").read_text(encoding="utf-8").splitlines(), 1):
        if not line.startswith("|"):
            continue
        values = cells(line)
        if values == list(COLUMNS) or all(value == "---" for value in values):
            continue
        if len(values) != len(COLUMNS) or not all(values):
            raise ValueError(f"invalid Live World matrix columns at line {number}")
        req = dict(zip(COLUMNS, values))
        ident = req["Requirement ID"]
        state = req["Status"]
        if ident in anchors or ident not in expected or state not in STATES or req["Priority"] != "Mandatory":
            raise ValueError(f"invalid or duplicate Live World requirement {ident}")
        contract_line, text = expected[ident]
        if req["Requirement"] != f"{text} [契约](../{LIVE_WORLD_CONTRACT}?plain=1#L{contract_line})":
            raise ValueError(f"Live World requirement text or source has drifted for {ident}")
        refs = set(LIVE_WORLD_EVIDENCE.findall(req["Evidence"]))
        if set(EVIDENCE_LINK.findall(req["Evidence"])) - evidence_anchors:
            raise ValueError(f"unresolved Live World evidence anchor for {ident}")
        if state == "Verified" and (not refs or refs - evidence.keys() or any(
            req[key] in PLACEHOLDERS for key in ("Implementation", "Test", "Verification Command", "Runtime Mode")
        )):
            raise ValueError(f"incomplete Live World verification evidence for {ident}")
        anchors.add(ident)
        counts[state] += 1
    missing = expected.keys() - anchors
    if missing:
        raise ValueError(f"missing Live World requirements: {', '.join(sorted(missing))}")
    return {
        "checklist": {state: counts[state] for state in STATES},
        "checklistTotal": len(expected),
        "verificationPercent": f"{Decimal(counts['Verified']) * 100 / len(expected):.2f}",
    }

def interactive_checklist(contract):
    active = False
    group = None
    counts = Counter()
    entries = {}
    for line_no, line in enumerate(contract, 1):
        if line.startswith("# "):
            active = line.startswith("# 21. ")
        if not active:
            continue
        if line.startswith("## "):
            group = INTERACTIVE_GROUPS.get(line[3:])
        if requirement := re.match(r"^- \[[xX ]\] (.+)$", line):
            if group is None:
                raise ValueError(f"interactive checklist without group at line {line_no}")
            prefix, priority = group
            counts[prefix] += 1
            entries[f"{prefix}-{counts[prefix]:03d}"] = (line_no, requirement[1], priority)
    if not entries:
        raise ValueError("contract section 21 contains no checklist")
    return entries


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


def structured_requirements(contract, *, interactive=False):
    """Locate listed requirements, normative prose, and contract tables."""
    section = None
    in_code = False
    table_body = False
    required = set()
    ignored = {"3.1", "3.2"} if interactive else {"4.1"}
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
                if section not in ignored:
                    required.add(line_no)
            elif (not interactive or section not in ignored) and not line.startswith("#") and line.endswith("。") and NORMATIVE.search(line):
                required.add(line_no)
        else:
            columns = cells(line)
            if (interactive and len(columns) > 1) or (section in {"2.3", "12.3", "23"} and len(columns) == 2):
                if all(TABLE_SEPARATOR.fullmatch(value) for value in columns):
                    table_body = True
                elif table_body:
                    required.add(line_no)
    return required

def interactive_evidence_sections(evidence):
    sections = {}
    for section in re.split(r"^## ", evidence, flags=re.M):
        if match := re.match(r"(E[0-9]{2,})\s", section):
            identifier = match[1]
            if identifier in sections:
                raise ValueError(f"duplicate interactive evidence section: {identifier}")
            sections[identifier] = section
    return sections


def acceptance_report(directory, *, interactive=False):
    contract_path = INTERACTIVE_CONTRACT if interactive else "COMPLETION_GOAL.md"
    contract = (directory / contract_path).read_text(encoding="utf-8").splitlines()
    if interactive:
        directory = directory / "interactive-world-observation"
    matrix = (directory / "acceptance-matrix.md").read_text(encoding="utf-8").splitlines()
    evidence = (directory / "verification-evidence.md").read_text(encoding="utf-8").splitlines()
    expected = interactive_checklist(contract) if interactive else {
        ident: (*entry, ident.split("-")[1]) for ident, entry in checklist(contract).items()
    }
    requirement_source = INTERACTIVE_SOURCE if interactive else SOURCE
    evidence_id = INTERACTIVE_EVIDENCE if interactive else EVIDENCE_ID
    evidence_heading = re.compile(r"^## (E[0-9]{2,}\b.+)$") if interactive else EVIDENCE_HEADING
    evidence_anchors = {
        re.sub(r"[^\w -]", "", heading[1].lower()).replace(" ", "-")
        for line in evidence if (heading := evidence_heading.fullmatch(line))
    }
    citations = set(interactive_evidence_sections("\n".join(evidence))) if interactive else set()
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
        source = requirement_source.search(req["Requirement"])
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
            refs = set(evidence_id.findall(req["Evidence"]))
            if any(req[key] in PLACEHOLDERS for key in fields) or not refs or refs - citations:
                raise ValueError(f"incomplete verification evidence for {ident}")
        statuses[state] += 1
        if ident in expected or (not interactive and ident.startswith("CHK-")):
            entry = expected.get(ident)
            if not entry or entry[:2] != (contract_line, req["Requirement"][:source.start()]):
                raise ValueError(f"checklist text or source anchor has drifted for {ident}")
            if entry[2] != req["Priority"]:
                raise ValueError(f"checklist priority does not match {ident}")
            counts[state] += 1

    missing = expected.keys() - ids
    if missing:
        raise ValueError(f"missing checklist entries: {', '.join(sorted(missing))}")
    uncovered = structured_requirements(contract, interactive=interactive) - anchors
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


def verify_interactive_artifacts(docs):
    directory = docs / "interactive-world-observation"
    manifest = json.loads((directory / "evidence-manifest.json").read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("schemaVersion") != "v1":
        raise ValueError("unsupported interactive evidence manifest")
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise ValueError("empty interactive evidence manifest")

    sections = interactive_evidence_sections((directory / "verification-evidence.md").read_text(encoding="utf-8"))

    names = set()
    for entry in artifacts:
        if not isinstance(entry, dict):
            raise ValueError("invalid interactive artifact record")
        name, digest, run = (entry.get(key) for key in ("file", "sha256", "evidence"))
        if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", name) or name in names:
            raise ValueError(f"invalid or duplicate interactive artifact name: {name!r}")
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"invalid interactive artifact hash for {name}")
        if not isinstance(run, str) or f"](evidence/{name})" not in sections.get(run, ""):
            raise ValueError(f"unlinked interactive artifact {name}")
        path = directory / "evidence" / name
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"missing interactive artifact {name}")
        actual = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(256 * 1024), b""):
                actual.update(chunk)
        if actual.hexdigest() != digest:
            raise ValueError(f"interactive artifact hash mismatch for {name}")
        names.add(name)
    return len(names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docs", type=Path, default=Path(__file__).resolve().parents[1] / "docs" / "studio")
    contracts = parser.add_mutually_exclusive_group()
    contracts.add_argument("--interactive", action="store_true", help="validate the interactive world observation contract")
    contracts.add_argument("--live-world", action="store_true", help="validate the Live World Sandbox checklist")
    parser.add_argument("--verify-artifacts", action="store_true", help="verify archived interactive evidence files")
    args = parser.parse_args()
    if args.verify_artifacts and not args.interactive:
        parser.error("--verify-artifacts requires --interactive")
    try:
        report = live_world_report(args.docs) if args.live_world else acceptance_report(args.docs, interactive=args.interactive)
        if args.verify_artifacts:
            report["verifiedArtifacts"] = verify_interactive_artifacts(args.docs)
        print(json.dumps(report, sort_keys=True))
        return 0
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
