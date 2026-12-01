#!/usr/bin/env python3
"""Run a Windows NTFS capacity fixture split across native Mac and Windows Workers."""

from __future__ import annotations

import argparse
from base64 import b64decode, b64encode
from contextlib import ExitStack
from dataclasses import dataclass
from hashlib import sha256
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path, PureWindowsPath
import platform
from queue import Empty, Queue
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
from urllib.request import Request, urlopen

# The portable Windows distribution uses a ._pth file.
sys.path.insert(0, str(Path(__file__).resolve().parent))

import capacity
from capacity_resources import ResourceTarget, process_metrics
import capacity_windows_native as windows
from metrics_http import COUNTS_FIELD
import verify_wal_media as wal

MEMBERS = 3
WORKERS = 8
DEFAULT_PLACEMENT = "contiguous"
MAC_SIX = "mac-six"
WORKER_PLACEMENTS = {
    DEFAULT_PLACEMENT: ((0, 1, 2, 3), (4, 5, 6, 7)),
    "mac-interior": ((2, 3, 4, 5), (0, 1, 6, 7)),
    MAC_SIX: ((0, 2, 3, 4, 5, 7), (1, 6)),
}
PORT_COUNT = 2 * (MEMBERS + WORKERS)
MODES = ("smoke", "formal-10k", *windows.T_EDGE_MODES)
FIXTURE = "two-native-hosts-mac4-windows4-windows-ntfs-quorum"
MAC_SIX_FIXTURE = "two-native-hosts-mac6-windows2-windows-ntfs-quorum"
MAC_MANIFEST = "split-mac.json"
WINDOWS_MANIFEST = "split-windows.json"
FRAME = "DWE_NATIVE_SPLIT "
MAX_FRAME = 64 << 10
VOTER_KEYS = tuple(f"capacity-{i}" for i in range(MEMBERS))
# worldd has a five-second shutdown context and two three-second deferred closers.
MAC_SHUTDOWN_SECONDS = 12
MAC_KILL_SECONDS = 3


@dataclass(frozen=True)
class Ports:
    numbers: tuple[int, ...]
    worker_placement: str = DEFAULT_PLACEMENT
    persistent_samplers: bool = False
    t_edges: bool = False

    def __post_init__(self):
        if len(self.numbers) != PORT_COUNT or len(set(self.numbers)) != PORT_COUNT or any(
                type(port) is not int or not 1024 <= port <= 65535 for port in self.numbers):
            raise ValueError("expected 22 distinct unprivileged loopback ports")
        if self.worker_placement not in WORKER_PLACEMENTS:
            raise ValueError("unknown native Worker placement")
        if self.worker_placement == MAC_SIX and not (self.t_edges and self.persistent_samplers):
            raise ValueError("mac-six is restricted to T-edge modes with persistent samplers")
        if self.t_edges and (self.worker_placement not in ("mac-interior", MAC_SIX) or not self.persistent_samplers):
            raise ValueError("T edges require mac-interior Worker placement or mac-six, and persistent samplers")

    @property
    def mac_workers(self):
        return WORKER_PLACEMENTS[self.worker_placement][0]

    @property
    def windows_workers(self):
        return WORKER_PLACEMENTS[self.worker_placement][1]

    def endpoint(self, index):
        return f"127.0.0.1:{self.numbers[index]}"

    def store(self, index):
        return self.endpoint(index)

    def mesh(self, index):
        return self.endpoint(2 * MEMBERS + index)

    def ops(self, index):
        return self.endpoint(2 * MEMBERS + WORKERS + index)

    def views(self):
        return [self.endpoint(i) for i in range(PORT_COUNT)]

    def forwards(self):
        def argument(address):
            return f"{address}:{address}"

        return {
            "storage": [entry for i in range(MEMBERS) for entry in ("-L", argument(self.store(i)))],
            "mesh": [entry for i in self.windows_workers for entry in ("-L", argument(self.mesh(i)))] +
                    [entry for i in self.mac_workers for endpoint in (self.mesh(i), self.ops(i))
                     for entry in ("-R", argument(endpoint))],
        }


def file_digest(data):
    return sha256(data).hexdigest()


def host_identity():
    system, machine = platform.system(), platform.machine().lower()
    return {"system": system, "machine": machine,
            "id": file_digest((system + "\0" + machine + "\0" + platform.node()).encode())}


def identity_line(body, index):
    lines = [line for line in body.decode().splitlines() if line.startswith("dwe_world_worker_info{")]
    if len(lines) != 1 or f'node="node-{index}"' not in lines[0]:
        raise ValueError(f"node-{index} metrics do not identify the expected Worker")
    match = re.search(r'incarnation="([^"]+)"', lines[0])
    if match is None:
        raise ValueError(f"node-{index} metrics lack an incarnation")
    return lines[0], match.group(1)


def evidence_metrics(path):
    with path.open("rb") as stream:
        body = stream.read(capacity.METRICS_RESPONSE_LIMIT + 1)
    if len(body) > capacity.METRICS_RESPONSE_LIMIT:
        raise ValueError("Worker evidence exceeded the diagnostics size bound")
    return body


def host_worker_record(service, index, ports, owners, body):
    sockets = [ports.mesh(index), ports.ops(index)]
    if service.poll() is not None or any(owners.get(address) != service.pid for address in sockets):
        raise RuntimeError(f"node-{index} does not own both local listen sockets")
    _, incarnation = identity_line(body, index)
    return {"pid": service.pid, "ports": sockets, "incarnation": incarnation}


def netstat_owners(output):
    owners = {}
    for line in output.splitlines():
        fields = line.split()
        if len(fields) == 5 and fields[0] == "TCP" and fields[2] == "0.0.0.0:0" and (
                re.fullmatch(r"127\.0\.0\.1:\d+", fields[1]) and fields[4].isdigit()):
            if fields[1] in owners:
                raise ValueError("duplicate Windows loopback listener")
            owners[fields[1]] = int(fields[4])
    return owners


def windows_owners():
    netstat = Path(os.environ["SystemRoot"]) / "System32" / "netstat.exe"
    output = subprocess.check_output([str(netstat), "-ano", "-p", "tcp"], encoding="ascii",
                                     errors="replace", timeout=10)
    return netstat_owners(output)


def mac_owners(services):
    pids = ",".join(str(worker.pid) for worker in services.values())
    result = subprocess.run(["/usr/sbin/lsof", "-nP", "-a", "-p", pids, "-i4TCP", "-sTCP:LISTEN", "-Fpn"],
                            capture_output=True, text=True, timeout=10, check=True)
    owners, pid = {}, None
    for line in result.stdout.splitlines():
        if line.startswith("p"):
            pid = int(line[1:])
        elif re.fullmatch(r"n127\.0\.0\.1:\d+", line) and pid is not None:
            if line[1:] in owners:
                raise ValueError("duplicate macOS loopback listener")
            owners[line[1:]] = pid
    return owners


def voter_snapshot(ports):
    members = {}
    for i, name in enumerate(VOTER_KEYS):
        endpoint = "http://" + ports.store(i)
        request = Request(endpoint + "/v3/maintenance/status", data=b"{}", method="POST",
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=3) as response:
            raw = response.read(MAX_FRAME + 1)
        if len(raw) > MAX_FRAME:
            raise ValueError("oversized etcd status result")
        status = json.loads(raw)
        header = status["header"]
        fields = {key: header[key] for key in ("cluster_id", "member_id")}
        if any(type(value) is not str or not value.isdecimal() for value in fields.values()):
            raise ValueError("invalid etcd identity encoding")
        ids = {key: int(value) for key, value in fields.items()}
        if status.get("isLearner", False) or status.get("is_learner", False) or any(
                not 0 < value < 1 << 64 for value in ids.values()):
            raise ValueError("invalid etcd voter identity")
        members[name] = {"endpoint": endpoint, **ids}
    if len({row["cluster_id"] for row in members.values()}) != 1 or len(
            {row["member_id"] for row in members.values()}) != MEMBERS:
        raise ValueError("expected one etcd cluster with three distinct voting endpoints")
    return members


def bounds_array(bounds):
    return [bounds["Min"]["X"], bounds["Min"]["Y"], bounds["Max"]["X"], bounds["Max"]["Y"]]


def t_edge_nodes():
    return {f"node-{i}": list(bounds) for i, bounds in enumerate(capacity.T_EDGE_BOUNDS)}


def discover_bounds(value):
    assignments = value["assignments"]
    boxes = {row["node"]: bounds_array(row["bounds"]) for row in assignments}
    if (len(assignments) != WORKERS or boxes != t_edge_nodes() or bounds_array(value["bounds"]) != [0, 0, 4096, 4096]
            or any(row["cell"] != row["node"].replace("node-", "cell-") for row in assignments)
            or any(type(coord) is not int for box in boxes.values() for coord in box)):
        raise ValueError("observed T-edge topology differs from the fixed offer")
    return boxes


def t_edge_config(data):
    settings = json.loads(data)
    if (settings["world"], settings["space"], settings["chunk_size"], settings["index_size"]) != (
            "capacity", "overworld", 16, 16):
        raise ValueError("T-edge configuration changed the map or Chunk size")
    # A dedicated allowlisted projection. Never emit the private configuration.
    return {"bounds": bounds_array(settings["bounds"]), "chunk_size": settings["chunk_size"],
            "assignments": discover_bounds(settings)}


def active_t_edge(ports, index, secret, incarnation):
    endpoint = ports.mesh(index)
    connection = HTTPConnection("127.0.0.1", int(endpoint.rsplit(":", 1)[1]), timeout=3)
    try:
        connection.request("POST", "/internal/v3/discover", b"{}",
                           {"Content-Type": "application/json", "Authorization": "Bearer " + secret})
        with connection.getresponse() as response:
            raw = response.read(MAX_FRAME + 1)
            if response.status != 200 or len(raw) > MAX_FRAME or response.length not in (None, 0):
                raise ValueError(f"invalid T-edge discovery response from node-{index}")
    finally:
        connection.close()
    value = json.loads(raw)
    node = f"node-{index}"
    local = [member for member in value["members"] if member["node"] == node]
    if local != [{"node": node, "cell": f"cell-{index}", "endpoint": "http://" + endpoint, "incarnation": incarnation}]:
        raise ValueError(f"T-edge discovery did not identify the active node-{index} incarnation")
    return discover_bounds(value["topology"])[node]


def t_edge_capture(ports, config, expected_hash, workers):
    data = config.read_bytes()
    if file_digest(data) != expected_hash:
        raise ValueError("T-edge Worker configuration changed")
    summary = t_edge_config(data)
    secret = json.loads(data)["secret"]
    own_indices = [int(node.removeprefix("node-")) for node in workers]
    return {"config_sha256": expected_hash, "config": summary,
            "active": {f"node-{i}": active_t_edge(ports, i, secret, workers[f"node-{i}"]["incarnation"])
                       for i in own_indices}}


def send(output, **fields):
    data = FRAME + json.dumps(fields, separators=(",", ":"))
    if len(data) >= MAX_FRAME:
        raise ValueError("oversized control message")
    output.write(data + "\n")
    output.flush()


class Mailbox:
    def __init__(self, source, log=None):
        self.messages = Queue()
        self.closed = threading.Event()
        self.reader = threading.Thread(target=self.read, args=(source, log), daemon=True)
        self.reader.start()

    def read(self, source, log):
        try:
            while line := source.readline(MAX_FRAME):
                if not line.endswith("\n"):
                    raise ValueError("incomplete or oversized control line")
                if line.startswith(FRAME):
                    message = json.loads(line.removeprefix(FRAME))
                    if not isinstance(message, dict):
                        raise ValueError("expected a control object")
                    self.messages.put(message)
                elif log is not None:
                    log.write(line)
                    log.flush()
                else:
                    raise ValueError("unexpected control input")
        except (ValueError, OSError) as error:
            self.messages.put({"kind": "error", "message": str(error)})
        finally:
            self.closed.set()

    def receive(self, expected, *, timeout=30, check=None):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                message = self.messages.get(timeout=0.2)
            except Empty:
                if self.closed.is_set():
                    raise RuntimeError("split controller disconnected")
                if check is not None:
                    check()
                continue
            if message.get("kind") != expected:
                raise ValueError(f"unexpected split control message for {expected}")
            return message
        raise RuntimeError(f"split control timed out waiting for {expected}")


class ForwardedWorker:
    """Liveness proxy for the handshake. Deliberately has no local PID."""

    def __init__(self, mailbox):
        self.mailbox = mailbox

    def poll(self):
        return 1 if self.mailbox.closed.is_set() else None


class WindowsWorkers:
    def __init__(self, ports, mailbox, output):
        self.ports, self.mailbox, self.output = ports, mailbox, output
        self.workers, self.phases = {}, {}
        self.config_sha = None
        self.config = None

    def addresses(self, members, workers):
        if (members, workers) != (MEMBERS, WORKERS):
            raise ValueError("native split fixture requires exactly three voters and eight Workers")
        return self.ports.views()

    def start(self, services, index, command, log, environment):
        if index in self.ports.windows_workers:
            service = services.enter_context(capacity.process(command, log, **environment))
            self.workers[index] = service
            return service, True
        return ForwardedWorker(self.mailbox), False

    def launch_external(self, config, gomaxprocs):
        effective_limit = str(gomaxprocs) if gomaxprocs is not None else os.environ.get("GOMAXPROCS")
        if effective_limit != "4":
            raise ValueError("Windows Workers do not use the fixed GOMAXPROCS=4 limit")
        data = config.read_bytes()
        self.config_sha = file_digest(data)
        self.config = config
        if self.ports.t_edges:
            t_edge_config(data)
        send(self.output, kind="launch", config=b64encode(data).decode(), sha256=self.config_sha,
             gomaxprocs=int(effective_limit), worker_placement=self.ports.worker_placement,
             persistent_samplers=self.ports.persistent_samplers, t_edges=self.ports.t_edges)
        reply = self.mailbox.receive("launched", timeout=60)
        if (reply.get("sha256") != self.config_sha or reply.get("worker_placement") != self.ports.worker_placement
                or reply.get("persistent_samplers", False) is not self.ports.persistent_samplers
                or reply.get("t_edges", False) is not self.ports.t_edges):
            raise ValueError("remote Worker launch used different mesh configuration or Worker placement")

    def check(self):
        if self.mailbox.closed.is_set() or any(worker.poll() is not None for worker in self.workers.values()):
            raise RuntimeError("a native split Worker or controller exited")

    def capture(self, dest, state):
        self.check()
        owners = windows_owners()
        forward_ports = [port for i in self.ports.mac_workers for port in (self.ports.mesh(i), self.ports.ops(i))]
        if any(not owners.get(port) or owners[port] in {worker.pid for worker in self.workers.values()}
               for port in forward_ports):
            raise RuntimeError("Windows reverse forwarding sockets are missing or collide with a local Worker")
        voters = {}
        for i, name in enumerate(VOTER_KEYS):
            pid = owners.get(self.ports.store(i))
            if not pid or owners.get(self.ports.endpoint(MEMBERS+i)) != pid:
                raise RuntimeError(f"{name} does not have one owner for its local client and Raft listeners")
            voters[name] = pid
        self.phases[state] = {
            "workers": {f"node-{i}": host_worker_record(worker, i, self.ports, owners,
                                                       evidence_metrics(dest / f"worker-{i}-{state}.prom"))
                        for i, worker in self.workers.items()},
            "voters": voter_snapshot(self.ports),
            "voter_listener_pids": voters,
            "forward_listeners": forward_ports,
        }
        if self.ports.t_edges:
            phase = self.phases[state]
            phase["t_edge_evidence"] = t_edge_capture(self.ports, self.config, self.config_sha, phase["workers"])
        send(self.output, kind=state)
        self.mailbox.receive(state + "-captured", timeout=60)

    def finish(self, output, status, sampler_counts, mode):
        windows.write(output / WINDOWS_MANIFEST, {
            "host": host_identity(), "ports": self.ports.numbers, "shared_config_sha256": self.config_sha,
            "worker_placement": self.ports.worker_placement,
            "phases": self.phases, "capacity_exit": status, "mode": mode,
            "persistent_samplers": self.ports.persistent_samplers, "t_edges": self.ports.t_edges,
            **({COUNTS_FIELD: sampler_counts} if self.ports.persistent_samplers else {}),
            "cleanup": {f"node-{i}": worker.poll() for i, worker in self.workers.items()},
            "tool_sha256": windows.sha(Path(__file__)),
        })


def mac_executable(path):
    with path.open("rb") as stream:
        header = stream.read(8)
        if header != struct.pack("<II", 0xFEEDFACF, 0x0100000C):
            raise ValueError("expected Darwin arm64 Mach-O worldd")
        if not 0 < path.stat().st_size <= 100 << 20:
            raise ValueError("worldd binary exceeds size bound")
        image = stream.read()
    fields = ["path\tdistributed_world_engine/cmd/worldd\n", "build\tGOOS=darwin\n",
              "build\tGOARCH=arm64\n", "build\tCGO_ENABLED=0\n",
              f"build\tvcs.revision={windows.COMMIT}\n", "build\tvcs.modified=false\n"]
    if not all(field.encode() in image for field in fields) or b"go1.27.1" not in image:
        raise ValueError("Mac worldd does not match the fixture's clean Go 1.27.1 source revision")


class MacWorkers:
    def __init__(self, ports, output, binary, services, private):
        self.ports, self.output, self.binary, self.services = ports, output, binary, services
        self.config = private / "mesh.json"
        self.workers, self.phases = {}, {}
        self.config_sha = None
        self.stopping = False

    def launch(self, message):
        if message.get("worker_placement") != self.ports.worker_placement:
            raise ValueError("Windows launch does not match the selected Worker placement")
        if message.get("persistent_samplers", False) is not self.ports.persistent_samplers:
            raise ValueError("Windows launch does not match the selected sampler transport")
        if message.get("t_edges", False) is not self.ports.t_edges:
            raise ValueError("Windows launch does not match the selected topology")
        data = b64decode(message["config"], validate=True)
        if self.ports.t_edges:
            t_edge_config(data)
        self.config_sha = file_digest(data)
        limit = message["gomaxprocs"]
        if self.config_sha != message["sha256"] or type(limit) is not int or limit != 4:
            raise ValueError("Mac Worker launch does not match the fixed capacity configuration")
        settings = json.loads(data)
        if settings["store_endpoints"] != ["http://" + self.ports.store(i) for i in range(MEMBERS)] or [
                (row["node"], row["cell"]) for row in settings["assignments"]] != [
                (f"node-{i}", f"cell-{i}") for i in range(WORKERS)]:
            raise ValueError("shared configuration does not name the planned voters or Worker and Cell assignments")
        self.config.write_bytes(data)
        self.config.chmod(0o600)
        checks = []
        for i in self.ports.mac_workers:
            address, ops = self.ports.mesh(i), self.ports.ops(i)
            command = capacity.worker_command(str(self.binary), self.config, i, address, ops,
                                              ",".join(settings["store_endpoints"]))
            log = self.services.enter_context((self.output / f"mac-worker-{i}.log").open("w"))
            worker = subprocess.Popen(command, cwd=capacity.ROOT, stdout=log, stderr=subprocess.STDOUT,
                                      **capacity.role_env_options(limit))
            self.workers[i] = worker
            checks.append((worker, "http://" + address + "/readyz"))
        capacity.wait_ready(checks)

    def check(self):
        if any(worker.poll() is not None for worker in self.workers.values()):
            raise RuntimeError("a Mac Worker exited")

    def stop(self):
        if self.stopping:
            return
        self.stopping = True
        live = [worker for worker in self.workers.values() if worker.poll() is None]
        for worker in live:
            worker.terminate()
        pending = wait_owned_workers(live, MAC_SHUTDOWN_SECONDS)
        for worker in pending:
            worker.kill()
        if wait_owned_workers(pending, MAC_KILL_SECONDS):
            raise RuntimeError("failed to reap a Mac Worker within the cleanup deadline")

    def capture(self, state, tunnels):
        self.check()
        if windows.sha(self.config) != self.config_sha:
            raise ValueError("Mac Worker configuration changed")
        owners = mac_owners({**self.workers, **tunnels})
        forward_ports = {**{self.ports.store(i): "storage" for i in range(MEMBERS)},
                         **{self.ports.mesh(i): "mesh" for i in self.ports.windows_workers}}
        if any(owners.get(port) != tunnels[role].pid for port, role in forward_ports.items()):
            raise RuntimeError("Mac local forwards are missing or owned by a different process")
        workers = {}
        for i, worker in self.workers.items():
            body = capacity.fetch_worker_metrics(self.ports.ops(i))
            (self.output / f"worker-{i}-{state}.prom").write_bytes(body)
            workers[f"node-{i}"] = host_worker_record(worker, i, self.ports, owners, body)
        ready = []
        for i in self.ports.windows_workers:
            with urlopen("http://" + self.ports.mesh(i) + "/readyz", timeout=2) as response:
                if response.status != 200:
                    raise RuntimeError(f"Windows node-{i} is unreachable through its forward")
                ready.append(f"node-{i}")
        resources = process_metrics([ResourceTarget(f"node-{i}", "worker", worker) for i, worker in self.workers.items()])
        if resources["missing"]:
            raise RuntimeError("Mac process observation does not cover all native Workers")
        self.phases[state] = {"workers": workers, "voters": voter_snapshot(self.ports), "windows_ready": ready,
                              "forward_listeners": forward_ports, "local_process_snapshot": resources}
        if self.ports.t_edges:
            self.phases[state]["t_edge_evidence"] = t_edge_capture(self.ports, self.config, self.config_sha, workers)

    def acknowledge_capture(self, state, tunnels, output):
        self.capture(state, tunnels)
        if state == "after":
            # Windows is waiting for the reply with its etcd cluster still live.
            self.stop()
        send(output, kind=state + "-captured")


def ssh_options(args):
    if not re.fullmatch(r"[a-zA-Z0-9_.-]+@[a-zA-Z0-9_.-]+", args.windows_host) or args.windows_host.startswith("-"):
        raise ValueError("give a fixed SSH account and Windows IPv4 or DNS name")
    known = args.known_hosts.resolve(strict=True)
    key = args.identity.resolve(strict=True)
    return ["/usr/bin/ssh", "-F", "/dev/null", "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "StrictHostKeyChecking=yes",
            "-o", f"UserKnownHostsFile={known}", "-o", "GlobalKnownHostsFile=/dev/null", "-o", "ForwardAgent=no",
            "-o", "ControlMaster=no", "-o", "ControlPath=none", "-o", "ExitOnForwardFailure=yes", "-o", "ConnectTimeout=7",
            "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=2", "-i", str(key)]


def validate_drive_swap(ports, output, backend_root):
    wal.require(ports.worker_placement == MAC_SIX and ports.t_edges and ports.persistent_samplers,
                "swapped storage requires mac-six, T-edge mode and persistent samplers")
    wal.require(backend_root is None, "swapped WAL and a separate backend cannot be combined")
    windows.placement.swapped_wal_root(output)


def windows_invocation(args, ports):
    def literal(value):
        if not value or any(char in value for char in "\r\n\0"):
            raise ValueError("invalid Windows command argument")
        return "'" + value.replace("'", "''") + "'"

    paths = (args.windows_python, args.windows_tool, args.windows_output, args.windows_worldd, args.windows_bot,
             args.windows_etcd_zip)
    if args.windows_backend_root:
        paths += (args.windows_backend_root,)
    if any(not PureWindowsPath(path).is_absolute() for path in paths):
        raise ValueError("give absolute Windows fixture paths")
    command = [args.windows_python, "-X", "utf8", "-B", args.windows_tool, "windows", "--mode", args.mode,
               "--output", args.windows_output, "--worldd", args.windows_worldd, "--bot", args.windows_bot,
               "--etcd-zip", args.windows_etcd_zip, "--ports", ",".join(map(str, ports.numbers))]
    if ports.worker_placement != DEFAULT_PLACEMENT:
        command.extend(("--worker-placement", ports.worker_placement))
    if ports.persistent_samplers:
        command.append("--persistent-samplers")
    if args.windows_backend_root:
        command.extend(("--backend-root", args.windows_backend_root))
    if getattr(args, "swap_storage_drives", False):
        validate_drive_swap(ports, args.windows_output, args.windows_backend_root)
        command.append("--swap-storage-drives")
    powershell = "& " + " ".join(literal(value) for value in command) + "; exit $LASTEXITCODE"
    return ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand",
            b64encode(powershell.encode("utf-16-le")).decode()]


def stop_owned(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def wait_owned_workers(workers, timeout):
    deadline = time.monotonic() + timeout
    pending = []
    for worker in workers:
        try:
            worker.wait(timeout=max(0, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            pending.append(worker)
    return pending


def close_control(process):
    process.stdin.close()
    if process.poll() is None:
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            stop_owned(process)


def windows_run(args):
    ports = Ports(tuple(int(port) for port in args.ports.split(",")), args.worker_placement,
                  args.persistent_samplers, args.mode in windows.T_EDGE_MODES)
    root = args.output.resolve()
    if os.path.lexists(args.output):
        raise ValueError("use a fresh Windows evidence path")
    swap = getattr(args, "swap_storage_drives", False)
    if swap:
        validate_drive_swap(ports, root, args.backend_root)
    group = WindowsWorkers(ports, Mailbox(sys.stdin), sys.stdout)
    value = 1
    try:
        value = windows.run(args.mode, root, args.worldd, args.bot, args.etcd_zip, args.backend_root,
                            worker_group=group, persistent_samplers=ports.persistent_samplers,
                            **({"swap_storage_drives": True} if swap else {}))
    except (HTTPException, OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(error, file=sys.stderr)
    finally:
        summary = {}
        if ports.persistent_samplers:
            case = root / f"mmo-20hz-{WORKERS}" / "capacity" / f"mmo-{WORKERS}"
            try:
                summary[COUNTS_FIELD] = windows.sampler_counts(case)
            except (KeyError, OSError, TypeError, ValueError) as error:
                print(f"sampler connection evidence unavailable: {error}", file=sys.stderr)
        if group.config_sha is not None:
            group.finish(root, value, summary.get(COUNTS_FIELD), args.mode)
        try:
            send(sys.stdout, kind="done", exit_code=value, **summary)
        except BrokenPipeError:
            pass
        group.mailbox.reader.join(15)
    return value


def mac_run(args):
    if (platform.system(), platform.machine()) != ("Darwin", "arm64"):
        raise ValueError("start the Windows fixture from a native Darwin arm64 host")
    ports = Ports(tuple(int(address.rsplit(":", 1)[1]) for address in capacity.addresses(PORT_COUNT)),
                  args.worker_placement, args.persistent_samplers, args.mode in windows.T_EDGE_MODES)
    swap = getattr(args, "swap_storage_drives", False)
    if swap:
        validate_drive_swap(ports, args.windows_output, args.windows_backend_root)
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    binary = output / "worldd"
    shutil.copy2(args.worldd.resolve(strict=True), binary)
    mac_executable(binary)
    command = ssh_options(args)
    for name in list(os.environ):
        if name.upper() in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "GODEBUG", "GOMEMLIMIT", "GOGC"}:
            del os.environ[name]
    os.environ["NO_PROXY"] = "127.0.0.1,localhost"
    forwards = ports.forwards()
    status = 1
    group, tunnels, done = None, {}, {}
    try:
        with ExitStack() as services:
            private = Path(services.enter_context(tempfile.TemporaryDirectory(prefix="dwe-native-split-", dir=output)))
            for role, arguments in forwards.items():
                log = services.enter_context((output / f"tunnel-{role}.log").open("w"))
                process = subprocess.Popen(command + ["-NT", *arguments, args.windows_host], stdin=subprocess.DEVNULL,
                                           stdout=log, stderr=subprocess.STDOUT)
                tunnels[role] = process
                services.callback(stop_owned, process)
            raw = services.enter_context((output / "control-output.log").open("w", encoding="utf-8"))
            errors = services.enter_context((output / "control-stderr.log").open("w", encoding="utf-8"))
            control = subprocess.Popen(command + ["-T", args.windows_host, *windows_invocation(args, ports)],
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=errors,
                                       text=True, encoding="utf-8", errors="replace", bufsize=1)
            mailbox = Mailbox(control.stdout, raw)
            services.callback(mailbox.reader.join, 2)
            services.callback(close_control, control)
            worker_logs = services.enter_context(ExitStack())
            group = MacWorkers(ports, output, binary, worker_logs, private)
            # Unwind Workers first, including when launch or a capture fails.
            services.callback(group.stop)

            def check():
                group.check()
                if any(process.poll() is not None for process in tunnels.values()):
                    raise RuntimeError("a pinned SSH forwarding transport exited")

            group.launch(mailbox.receive("launch", timeout=120, check=check))
            send(control.stdin, kind="launched", sha256=group.config_sha, worker_placement=ports.worker_placement,
                 persistent_samplers=ports.persistent_samplers, t_edges=ports.t_edges)
            for state in ("before", "after"):
                mailbox.receive(state, timeout=3150 if state == "after" else 45, check=check)
                group.acknowledge_capture(state, tunnels, control.stdin)
            done = mailbox.receive("done", timeout=60)
            control.stdin.close()
            status = control.wait(timeout=10)
            if type(done["exit_code"]) is not int or status != done["exit_code"]:
                raise ValueError("Windows capacity exit status does not match the control receipt")
    finally:
        if group is not None:
            windows.write(output / MAC_MANIFEST, {
                "host": host_identity(), "ports": ports.numbers, "shared_config_sha256": group.config_sha,
                "worker_placement": ports.worker_placement,
                "persistent_samplers": ports.persistent_samplers, "t_edges": ports.t_edges,
                **({COUNTS_FIELD: done.get(COUNTS_FIELD)} if ports.persistent_samplers else {}),
                "windows_output": args.windows_output, "mode": args.mode, "capacity_exit": status,
                "windows_backend_split": args.windows_backend_root is not None,
                **({"swap_storage_drives": True} if swap else {}),
                "phases": group.phases, "worldd_sha256": windows.sha(binary), "commit": windows.COMMIT,
                "tool_sha256": windows.sha(Path(__file__)), "forwarding": forwards,
                "cleanup": {f"node-{i}": worker.poll() for i, worker in group.workers.items()},
                "transport_cleanup": {role: process.poll() for role, process in tunnels.items()},
            })
    return status


def require_named(entries, indices, what):
    names = {f"node-{i}" for i in indices}
    wal.require(set(entries) == names, f"{what} must match the fixed native Worker placement")
    return names


def check_worker_side(records, indices, ports, read_metrics):
    require_named(records, indices, "listener evidence")
    pids = set()
    for i in indices:
        record = records[f"node-{i}"]
        body = read_metrics(i)
        _, incarnation = identity_line(body, i)
        pid = record["pid"]
        wal.require(type(pid) is int and pid > 0 and pid not in pids and
                    record["ports"] == [ports.mesh(i), ports.ops(i)] and record["incarnation"] == incarnation,
                    f"node-{i} PID, role, ports or incarnation disagree")
        pids.add(pid)


def verify_windows_process_identities(path, targets):
    expected = {(row["name"], row["role"], row["pid"]) for row in targets}
    found = False
    for row in wal.rows(path):
        if row["kind"] != "process":
            continue
        identities = [(item["name"], item["role"], item["pid"]) for item in row.get("processes", ())]
        wal.require("error" not in row and not row.get("missing") and len(identities) == len(expected) and
                    set(identities) == expected and all(type(item[2]) is int for item in identities),
                    "Windows process sample does not match the two fixed local Workers, voters and Bot")
        found = True
    wal.require(found, "no native Windows process identity samples")


def verify_placement(mac_root, windows_root, mac, win, worker_placement=DEFAULT_PLACEMENT, *, t_edges=False):
    wal.require(mac.get("t_edges", False) is win.get("t_edges", False) is t_edges,
                "host evidence did not select the expected T-edge layout")
    wal.require(mac.get("worker_placement") == win.get("worker_placement") == worker_placement,
                "evidence does not match the selected Worker placement")
    wal.require(mac["host"]["system"] == "Darwin" and mac["host"]["machine"] == "arm64" and
                win["host"]["system"] == "Windows" and win["host"]["machine"] == "amd64" and
                mac["host"]["id"] != win["host"]["id"] and
                all(re.fullmatch(r"[0-9a-f]{64}", host["id"]) for host in (mac["host"], win["host"])),
                "host evidence does not identify separate native Darwin arm64 and Windows amd64 Workers")
    ports = Ports(tuple(mac["ports"]), worker_placement, mac.get("persistent_samplers", False), t_edges)
    config_hash = mac["shared_config_sha256"]
    scripts = windows.sha(Path(__file__))
    mac_executable(mac_root / "worldd")
    build = wal.read(windows_root / "build.json")
    wal.require(mac["ports"] == win["ports"] and mac["forwarding"] == ports.forwards() and
                re.fullmatch(r"[0-9a-f]{64}", config_hash) and config_hash == win["shared_config_sha256"] and
                mac["commit"] == build["commit"] == windows.COMMIT and mac["worldd_sha256"] == windows.sha(mac_root / "worldd") and
                scripts == mac["tool_sha256"] == win["tool_sha256"],
                "commands did not share the pinned executable revision, port plan, tool or mesh configuration")
    for manifest, indices in ((mac, ports.mac_workers), (win, ports.windows_workers)):
        require_named(manifest["cleanup"], indices, "cleanup evidence")
        wal.require(all(type(code) is int for code in manifest["cleanup"].values()) and
                    set(manifest["phases"]) == {"before", "after"} and
                    manifest["phases"]["before"]["workers"] == manifest["phases"]["after"]["workers"],
                    "a Worker restarted, changed ownership or lacks owned cleanup")
    wal.require(set(mac["transport_cleanup"]) == {"storage", "mesh"} and
                all(type(code) is int for code in mac["transport_cleanup"].values()),
                "SSH tunnel teardown is unverified")
    arm = windows_root / "mmo-20hz-8"
    case = arm / "capacity" / "mmo-8"
    layout = wal.read(case / "etcd-layout.json")
    membership = wal.check_cluster(case, layout, False, native_path=PureWindowsPath)
    expected_voters = {}
    for i, name in enumerate(VOTER_KEYS):
        endpoint = "http://" + ports.store(i)
        member = next(row for row in layout["configured_members"] if row["name"] == name)
        wal.require(member["client"] == endpoint and member["peer"] == "http://" + ports.endpoint(MEMBERS+i),
                    "Windows etcd listening and peer endpoints differ from the fixed plan")
        expected_voters[name] = {"endpoint": endpoint, "cluster_id": int(membership["cluster_id"], 16),
                                 "member_id": int(membership["members"][name]["member_id"], 16)}
    targets = wal.read(case / "resource-observation.json")["targets"]
    registered_etcd = {row["name"]: row["pid"] for row in targets if row["role"] == "etcd"}
    for state in ("before", "after"):
        left, right = mac["phases"][state], win["phases"][state]
        wal.require(left["voters"] == right["voters"] == expected_voters and right["voter_listener_pids"] == registered_etcd,
                    "the forwarded endpoints do not resolve to the same three Windows voters")
        wal.require(left["windows_ready"] == [f"node-{i}" for i in ports.windows_workers] and
                    left["forward_listeners"] == {**{ports.store(i): "storage" for i in range(MEMBERS)},
                                                   **{ports.mesh(i): "mesh" for i in ports.windows_workers}} and
                    right["forward_listeners"] == [port for i in ports.mac_workers for port in (ports.mesh(i), ports.ops(i))],
                    "peer or storage forwarding was incomplete")
        check_worker_side(left["workers"], ports.mac_workers, ports, lambda i: evidence_metrics(mac_root / f"worker-{i}-{state}.prom"))
        check_worker_side(right["workers"], ports.windows_workers, ports, lambda i: evidence_metrics(case / f"worker-{i}-{state}.prom"))
        local_resources = left["local_process_snapshot"]
        wal.require(not local_resources["missing"] and
                    {row["name"]: row["pid"] for row in local_resources["processes"]} ==
                    {name: row["pid"] for name, row in left["workers"].items()},
                    "Mac sample did not measure the same local Worker processes")
        for i in ports.mac_workers:
            direct = identity_line(evidence_metrics(mac_root / f"worker-{i}-{state}.prom"), i)
            forwarded = identity_line(evidence_metrics(case / f"worker-{i}-{state}.prom"), i)
            wal.require(direct == forwarded, f"node-{i} forwarded diagnostics differ from the actual Mac listener")
        wal.require(len({row["incarnation"] for row in (left["workers"] | right["workers"]).values()}) == WORKERS,
                    "a Worker incarnation is reused on another endpoint")
    local_targets = {row["name"]: row["pid"] for row in targets if row["role"] == "worker"}
    wal.require(local_targets == {name: row["pid"] for name, row in win["phases"]["before"]["workers"].items()} and
                len(targets) == len(ports.windows_workers) + MEMBERS + 1 and len({row["pid"] for row in targets}) == len(targets) and
                set(registered_etcd) == set(VOTER_KEYS) and all(type(row["pid"]) is int and row["pid"] > 0 for row in targets) and
                [row["name"] for row in targets if row["role"] == "bot"] == ["bot"],
                "Windows sampling used a forwarded Worker or missed an actual local process")
    if worker_placement == MAC_SIX:
        verify_windows_process_identities(case / "resource-samples.jsonl", targets)
    saved = wal.read(arm / "command.json")
    reported_root = PureWindowsPath(saved[saved.index("--output") + 1]).parent.parent
    status = int((arm / "capacity.exit").read_text())
    wal.require(reported_root == PureWindowsPath(mac["windows_output"]) and
                status == mac["capacity_exit"] == win["capacity_exit"],
                "Mac and Windows evidence belongs to a different fixture or exit status")
    result = {"cluster_id": membership["cluster_id"], "worker_placement": worker_placement,
              "workers": {"mac": mac["phases"]["before"]["workers"], "windows": win["phases"]["before"]["workers"]}}
    if worker_placement == MAC_SIX:
        result["role_counts"] = {"mac_workers": len(result["workers"]["mac"]),
                                 "windows_workers": len(local_targets), "windows_voters": len(registered_etcd),
                                 "windows_bots": sum(row["role"] == "bot" for row in targets)}
    if t_edges:
        full = t_edge_nodes()
        config = {"bounds": [0, 0, 4096, 4096], "chunk_size": 16, "assignments": full}
        for manifest, indices in ((mac, ports.mac_workers), (win, ports.windows_workers)):
            expected = {"config_sha256": config_hash, "config": config,
                        "active": {f"node-{i}": full[f"node-{i}"] for i in indices}}
            for state in ("before", "after"):
                actual = manifest["phases"][state].get("t_edge_evidence")
                wal.require(json.dumps(actual, sort_keys=True) == json.dumps(expected, sort_keys=True),
                            f"{manifest['host']['system']} {state} T-edge proof differs from the fixed geometry")
        result["active_cell_bounds"] = full
    return result


def verify(args):
    mac_root, windows_root = args.mac_evidence.resolve(strict=True), args.windows_evidence.resolve(strict=True)
    fixture = MAC_SIX_FIXTURE if args.worker_placement == MAC_SIX else FIXTURE
    result = {"fixture": fixture, "passed": False, "issues": []}
    storage_result = None
    try:
        mac, win = wal.read(mac_root / MAC_MANIFEST), wal.read(windows_root / WINDOWS_MANIFEST)
        mode = mac["mode"]
        wal.require(mode in MODES and type(mac["windows_backend_split"]) is bool, "invalid split mode")
        swap = getattr(args, "swap_storage_drives", False)
        wal.require(mac.get("swap_storage_drives", False) is swap,
                    "captured storage drive selection differs from the verifier")
        selected = getattr(args, "mode", None)
        wal.require(selected == mode or (selected is None and mode not in windows.T_EDGE_MODES),
                    "captured mode differs from the explicitly selected verifier mode")
        if mode in windows.T_EDGE_MODES:
            wal.require(win.get("mode") == mode, "Windows evidence used a different T-edge mode")
        result["mode"] = mode
        persistent_samplers = args.persistent_samplers
        wal.require(mac.get("persistent_samplers", False) is win.get("persistent_samplers", False) is persistent_samplers,
                    "Mac and Windows sampler transport differs from the verifier selection")
        if swap:
            wal.require(not mac["windows_backend_split"], "swapped WAL and a separate backend cannot be combined")
            ports = Ports(tuple(mac["ports"]), args.worker_placement, persistent_samplers, mode in windows.T_EDGE_MODES)
            validate_drive_swap(ports, mac["windows_output"], None)
            result["swap_storage_drives"] = True
        result["persistent_samplers"] = persistent_samplers
        result["placement"] = verify_placement(mac_root, windows_root, mac, win, args.worker_placement,
                                               t_edges=mode in windows.T_EDGE_MODES)
        storage_result = args.output.with_name(args.output.stem + "-windows-gates.json")
        native_status = windows.verify(mode, windows_root, storage_result,
                                       separate_backend=mac["windows_backend_split"], worker_group=True,
                                       persistent_samplers=persistent_samplers,
                                       **({"swap_storage_drives": True} if swap else {}))
        windows_gates = wal.read(storage_result)
        if native_status:
            result["issues"].extend(windows_gates["issues"])
        if persistent_samplers:
            captured = windows_gates.get(COUNTS_FIELD)
            wal.require(captured is not None and all(json.dumps(host.get(COUNTS_FIELD), sort_keys=True) ==
                        json.dumps(captured, sort_keys=True) for host in (mac, win)),
                        "sampler connection counts differ between the hosts and raw Windows samples")
            result[COUNTS_FIELD] = captured
        result["windows_gates"] = storage_result.name
        result["evidence_sha256"] = {MAC_MANIFEST: windows.sha(mac_root / MAC_MANIFEST),
                                     WINDOWS_MANIFEST: windows.sha(windows_root / WINDOWS_MANIFEST),
                                     storage_result.name: windows.sha(storage_result),
                                     **{f"mac/worker-{i}-{state}.prom": windows.sha(mac_root / f"worker-{i}-{state}.prom")
                                        for i in WORKER_PLACEMENTS[args.worker_placement][0] for state in ("before", "after")}}
        result["passed"] = native_status == 0 and not result["issues"]
    except (ArithmeticError, IndexError, KeyError, OSError, StopIteration, TypeError, ValueError) as error:
        result["issues"].append(str(error))
    windows.write(args.output, result)
    print(json.dumps({"fixture": fixture, "passed": result["passed"], "issues": result["issues"]}))
    return int(not result["passed"])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    mac = actions.add_parser("run", help="start pinned SSH forwards and all eight native Workers")
    mac.add_argument("--output", type=Path, required=True, help="new private Mac evidence directory")
    mac.add_argument("--mode", choices=MODES, required=True)
    mac.add_argument("--worldd", type=Path, required=True, help="Darwin arm64 worldd matching the Windows fixture")
    mac.add_argument("--identity", type=Path, required=True)
    mac.add_argument("--known-hosts", type=Path, required=True)
    for option in ("host", "python", "tool", "output", "worldd", "bot", "etcd-zip"):
        mac.add_argument(f"--windows-{option}", required=True)
    mac.add_argument("--windows-backend-root")
    native = actions.add_parser("windows", help="Windows-side control program started by the pinned launcher")
    native.add_argument("--mode", choices=MODES, required=True)
    native.add_argument("--ports", required=True)
    for option in ("output", "worldd", "bot", "etcd-zip"):
        native.add_argument(f"--{option}", type=Path, required=True)
    native.add_argument("--backend-root", type=Path)
    both = actions.add_parser("verify", help="recompute placement, quorum and capacity evidence offline")
    both.add_argument("--mode", choices=MODES, help="explicit fixture selection (required for T-edge evidence)")
    for option in ("mac-evidence", "windows-evidence", "output"):
        both.add_argument(f"--{option}", type=Path, required=True)
    for subcommand in (mac, native, both):
        subcommand.add_argument("--worker-placement", choices=WORKER_PLACEMENTS, default=DEFAULT_PLACEMENT,
                                help="fixed physical Worker assignment (mac-six requires a T-edge mode)")
        subcommand.add_argument("--persistent-samplers", action="store_true",
                                help="reuse HTTP connections in the two Windows workload metrics samplers")
        subcommand.add_argument("--swap-storage-drives", action="store_true",
                                help="use I:/ for WAL and C:/ for backend in the scoped mac-six T-edge fixture")
    args = parser.parse_args(argv)
    return {"run": mac_run, "verify": verify, "windows": windows_run}[args.action](args)


if __name__ == "__main__":
    raise SystemExit(main())
