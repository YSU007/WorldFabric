#!/usr/bin/env python3
"""Check that Studio consumers cannot become dependencies of the Runtime."""
from pathlib import Path
import argparse
import json
import subprocess
import sys


RUNTIME = (
    "./engine/...", "./profiles/...", "./protocol/...",
    "./internal/authority/...", "./internal/authoritykv/...", "./internal/gateway/...",
    "./internal/meshdir/...", "./internal/meshnode/...", "./internal/meshreplica/...",
    "./internal/profilemesh/...", "./internal/runtimeevents/...", "./internal/telemetry/...",
)
DAEMONS = ("./cmd/worldd", "./cmd/gatewayd", "./cmd/coordinatord")
CONSUMERS = ("./cmd/studiod", "./cmd/wfctl", "./scenario/standard")
STUDIO_PACKAGES = ("cmd/studiod", "cmd/wfctl", "internal/studio", "scenario", "recording", "web/studio")
WEBSOCKETS = ("github.com/coder/websocket", "github.com/gorilla/websocket", "nhooyr.io/websocket")


def go_output(go, root, *args):
    result = subprocess.run([go, *args], cwd=root, capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result.stdout


def is_under(path, prefix):
    return path == prefix or path.startswith(prefix + "/")


def audit(go, root):
    module = go_output(go, root, "list", "-m", "-f", "{{.Path}}").strip()
    studio = tuple(f"{module}/{path}" for path in STUDIO_PACKAGES) + WEBSOCKETS
    management = f"{module}/management"
    protocol = f"{management}/v1"
    groups = (
        ("Runtime libraries", RUNTIME, (*studio, management, f"{module}/internal/managementhttp"), ()),
        ("Runtime daemons", DAEMONS, studio, (protocol,)),
        ("Management adapters", ("./management/...",), studio, (protocol,)),
        *((package, (package,), (), (protocol,)) for package in CONSUMERS),
    )
    checked = {}
    violations = []
    for label, targets, forbidden, required in groups:
        dependencies = set(go_output(go, root, "list", "-deps", "-f", "{{.ImportPath}}", *targets).splitlines())
        checked[label] = len(dependencies)
        for path in sorted(dependencies):
            if any(is_under(path, prefix) for prefix in forbidden):
                violations.append(f"{label} depends on {path}")
        for path in required:
            if path not in dependencies:
                violations.append(f"{label} is missing its dependency on {path}")
    return {"dependencyCounts": checked, "violations": violations}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", default="go", help="Go executable")
    args = parser.parse_args()
    try:
        report = audit(args.go, Path(__file__).resolve().parents[1])
    except (OSError, RuntimeError) as err:
        print(err, file=sys.stderr)
        return 1
    print(json.dumps(report, sort_keys=True))
    return 1 if report["violations"] else 0


if __name__ == "__main__":
    sys.exit(main())
