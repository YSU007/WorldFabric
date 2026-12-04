#!/usr/bin/env python3
"""Verify Studio's largest supported diagnostic group on isolated loopback processes."""
import argparse
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
import json
import os
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

root = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--bin-dir", type=Path, required=True, help="directory with worldd, gatewayd, coordinatord and studiod")
parser.add_argument("--output", type=Path, required=True, help="new directory for diagnostic samples and process logs")
parser.add_argument("--browser", action="store_true", help="also open the real Profiler using installed Chromium")
options = parser.parse_args()
bins, logs = options.bin_dir.resolve(), options.output.resolve()
logs.mkdir(parents=True)
environment = os.environ | {"GOMAXPROCS": "2"}
with ExitStack() as sockets:
    reserved = [sockets.enter_context(socket.socket()) for _ in range(27)]
    for port in reserved:
        port.bind(("127.0.0.1", 0))
    ports = [f"127.0.0.1:{port.getsockname()[1]}" for port in reserved]

prefix = "http://"
etcd, peer, directory, coordinator_management, studio = ports[:5]
workers, worker_management = ports[5:13], ports[13:21]
gateway_ports, gateway_management = ports[21:24], ports[24:27]
binaries = []
def launch(name, command):
    with (logs / (name + ".log")).open("wb") as log:
        service = subprocess.Popen(command, cwd=root, stdout=log, stderr=log, env=environment)
    binaries.append(service)
    return service

def get(url):
    with urllib.request.urlopen(url, timeout=2) as r:
        return json.load(r)

def ready(services):
    wait = time.monotonic() + 30
    pending = list(services)
    while pending and time.monotonic() < wait:
        rem = []
        for proc, url in pending:
            if proc.poll() is not None:
                raise RuntimeError(f"service exited before readiness: {url}")
            try:
                with urllib.request.urlopen(url, timeout=1) as response:
                    response.read()
            except OSError:
                rem.append((proc, url))
        if rem:
            time.sleep(0.12)
        pending = rem
    if pending:
        raise AssertionError([url for _, url in pending])

with tempfile.TemporaryDirectory(prefix="worldfabric-profiler-roster-") as data:
    try:
        ctrl = launch("etcd", ["etcd", "--name", "profiler", "--data-dir", data+"/etcd", "--log-level", "warn",
            "--listen-client-urls",prefix+etcd,"--advertise-client-urls",prefix+etcd,"--listen-peer-urls",prefix+peer,
            "--initial-advertise-peer-urls",prefix+peer,"--initial-cluster","profiler="+prefix+peer])
        ready([(ctrl, prefix+etcd+"/health")])
        mesh = json.loads((root / "deployments/mesh/config.json").read_text())
        mesh["world"], mesh["space"] = "profiler-world", "overworld"
        mesh["tick_interval"] = 200_000_000
        mesh["assignments"] = [{"node": f"worker-{i}", "cell": f"cell-{i}",
            "bounds":{"Min":{"X":-32+i*8,"Y":-32},"Max":{"X":-24+i*8,"Y":32}}} for i in range(8)]
        config = Path(data)/"mesh.json"
        config.write_text(json.dumps(mesh))
        config.chmod(0o600)
        manager = launch("coordinator", [bins/"coordinatord","-config",config,"-listen",directory,
            "-management-listen",coordinator_management])
        ready([(manager,prefix+directory+"/healthz")])
        worker_checks = []
        for i, (game, management) in enumerate(zip(workers,worker_management)):
            label = f"worker-{i}"
            process = launch(label,[bins/"worldd","-mesh",config,"-node",label,"-listen",game,
                "-advertise",prefix+game,"-directory",prefix+directory,"-store",prefix+etcd,"-management-listen",management])
            worker_checks.append((process, prefix+game+"/readyz"))
        ready(worker_checks)
        gateway_checks = []
        for i, (game, management) in enumerate(zip(gateway_ports,gateway_management)):
            label = f"gateway-{i}"
            process = launch(label,[bins/"gatewayd","-mesh",config,"-worlds",",".join(prefix+w for w in workers),
                "-listen",game,"-management-listen",management,"-management-id",label,"-join-token","local-profiler-fixture"])
            gateway_checks.append((process,prefix+game+"/healthz"))
        ready(gateway_checks)
        command=[bins/"studiod","-listen",studio,"-coordinator-management",prefix+coordinator_management]
        for listener in worker_management:
            command+=["-runtime",prefix+listener]
        for listener in gateway_management:
            command+=["-gateway-management",prefix+listener]
        dashboard = launch("studio",command)
        endpoint=prefix+studio+"/studio/v1"
        ready([(dashboard,endpoint+"/capabilities")])
        caps=get(endpoint+"/capabilities")
        parameters=urllib.parse.urlencode({"instance":caps["instanceId"],"world":caps["worldId"],"space":caps["spaces"][0]["id"]})
        url=endpoint+"/diagnostics/report?"+parameters
        report=get(url)
        time.sleep(1)
        until=time.monotonic()+12
        while time.monotonic()<until:
            report=get(url)
            metrics=Counter(m["scope"] for m in report["metrics"])
            if len(metrics)==12 and len(report["metrics"])>320 and not report["missingWorkers"]:
                break
            time.sleep(1)
        assert len(metrics)==12 and 320<len(report["metrics"])<=400 and not report["missingWorkers"], (metrics,report["missingWorkers"])
        for i in range(8):
            source=f"worker-{i}"
            actual={m["name"] for m in report["metrics"] if m["scope"]==source}
            assert {"worker.observer.retained","rpc.authority.rate","handoff.outcome.committed"} <= actual, (source,actual)
        (logs/"diagnostic-report.json").write_text(json.dumps(report))
        if options.browser:
            env = environment | {"WF_PROFILER_ORIGIN": prefix+studio}
            subprocess.run(["node", "--input-type=module", "-e", """
import { chromium } from 'playwright'
const browser = await chromium.launch({ headless: true, args: ['--use-gl=angle', '--use-angle=swiftshader', '--enable-unsafe-swiftshader'] })
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 920 } })
  await page.goto(process.env.WF_PROFILER_ORIGIN)
  await page.getByRole('status').getByText('Live connection').waitFor()
  await page.getByRole('button', { name: /^≋ Profiler$/ }).click()
  await page.getByRole('table', { name: 'Worker pressure' }).getByRole('rowheader', { name: 'worker-7' }).waitFor()
  const pressure = await page.getByRole('table', { name: 'Worker pressure' }).getByRole('rowheader').count()
  const samples = await page.getByRole('table', { name: 'Runtime metric samples' }).getByRole('row').count() - 1
  if (pressure !== 8 || samples <= 320 || samples > 400) throw new Error(JSON.stringify({ pressure, samples }))
  console.log(JSON.stringify({ pressureRows: pressure, metricRows: samples }))
} finally {
  await browser.close()
}
"""], cwd=root / "web/studio", env=env, timeout=35, check=True)
        print(json.dumps({"metrics":len(report["metrics"]),"sources":metrics,"missingWorkers":report["missingWorkers"]},sort_keys=True))
    finally:
        for service in reversed(binaries):
            if service.poll() is None:
                service.terminate()
        for service in binaries:
            try:
                service.wait(timeout=8)
            except subprocess.TimeoutExpired:
                service.kill()
                service.wait(timeout=5)
