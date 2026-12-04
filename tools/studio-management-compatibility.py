#!/usr/bin/env python3
"""Verify two releases of the Beacon fixture and wfctl over real loopback HTTP."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.request import urlopen


@contextmanager
def beacon(executable, log):
    with log.open("w+", encoding="utf-8") as output:
        process = subprocess.Popen([str(executable), "-listen", "127.0.0.1:0"], stdout=output, stderr=output)
        try:
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                match = re.search(r"listening at (127\.0\.0\.1:\d+)", log.read_text(encoding="utf-8"))
                if match:
                    break
                if process.poll() is not None:
                    raise RuntimeError(log.read_text(encoding="utf-8"))
                time.sleep(0.05)
            else:
                raise RuntimeError("Beacon fixture did not expose its loopback endpoint")
            yield "http://" + match[1]
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def inspect(wfctl, origin, expected_header):
    with urlopen(origin + "/management/v1/capabilities", timeout=3) as response:
        header = response.headers.get("WorldFabric-Management-Version")
        if header != expected_header:
            raise ValueError(f"unexpected management version header: {header!r}")
        capabilities = json.load(response)
    args = ["-runtime", origin]
    entity = json.loads(subprocess.check_output(
        [str(wfctl), "entities", "inspect", "-entity", "1", *args], timeout=6,
    ))
    page = json.loads(subprocess.check_output(
        [str(wfctl), "events", "watch", "-worker", "local", "-pages", "1", *args], timeout=6,
    ))
    if capabilities.get("apiVersion") != "v1" or entity.get("id") != "1" or entity.get("kind") != "survey-beacon":
        raise ValueError(f"incompatible Beacon inspection: {entity!r}")
    if page.get("sourceId") != "local" or not page.get("next", {}).get("generation") or not page.get("events"):
        raise ValueError(f"incompatible native event stream: {page!r}")
    return {"wireHeader": header, "apiVersion": capabilities["apiVersion"], "entity": entity["id"],
            "source": page["sourceId"], "eventCount": len(page["events"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("old-runtime", "old-wfctl", "new-runtime", "new-wfctl"):
        parser.add_argument("--" + name, type=lambda path: Path(path).resolve(strict=True), required=True)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="worldfabric-compatibility-") as folder:
        root = Path(folder)
        with beacon(args.old_runtime, root / "old.log") as old, beacon(args.new_runtime, root / "new.log") as new:
            results = {"newClientOldRuntime": inspect(args.new_wfctl, old, None),
                       "oldClientNewRuntime": inspect(args.old_wfctl, new, "v1")}
    print(json.dumps(results, sort_keys=True))


if __name__ == "__main__":
    main()
