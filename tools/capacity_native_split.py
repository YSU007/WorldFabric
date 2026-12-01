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
from types import SimpleNamespace
from urllib.request import Request, urlopen

# The portable Windows distribution uses a ._pth file.
sys.path.insert(0, str(Path(__file__).resolve().parent))

import capacity
from capacity_resources import ResourceTarget, collect_resources, process_metrics, write_resource_observation
import capacity_windows_native as windows
from metrics_http import COUNTS_FIELD
import split_bot
from capacity_sample_window import SampleWindow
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
    mac_bot: bool = False

    def __post_init__(self):
        if len(self.numbers) != PORT_COUNT or len(set(self.numbers)) != PORT_COUNT or any(
                type(port) is not int or not 1024 <= port <= 65535 for port in self.numbers):
            raise ValueError("expected 22 distinct unprivileged loopback ports")
        if self.worker_placement not in WORKER_PLACEMENTS:
            raise ValueError("unknown native Worker placement")
        if self.worker_placement == MAC_SIX and not (self.t_edges and self.persistent_samplers):
            raise ValueError("mac-six is restricted to T-edge modes with persistent samplers")
        if self.mac_bot and self.worker_placement != MAC_SIX:
            raise ValueError("Mac Bot is restricted to the mac-six persistent T-edge fixture")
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

    def worlds(self):
        return ",".join("http://" + self.mesh(i) for i in range(WORKERS))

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


def native_kv_bot_mesh(data, shared_sha):
    if file_digest(data) != shared_sha:
        raise ValueError("native KV Bot mesh source differs from the shared Worker configuration")
    settings = json.loads(data)
    if not isinstance(settings, dict) or settings.pop("etcd_native_kv", None) is not True:
        raise ValueError("native KV Bot mesh requires the explicit Worker-only flag")
    projected = (json.dumps(settings, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    return projected, {"shared_config_sha256": shared_sha, "bot_config_sha256": file_digest(projected),
                       "removed_fields": ["etcd_native_kv"]}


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

    def receive(self, expected, *, timeout=30, check=None, optional=False):
        deadline = time.monotonic() + timeout
        kinds = (expected,) if isinstance(expected, str) else expected
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                message = self.messages.get(timeout=min(0.2, remaining))
            except Empty:
                if self.closed.is_set():
                    raise RuntimeError("split controller disconnected")
                if check is not None:
                    check()
                continue
            if message.get("kind") not in kinds:
                raise ValueError(f"unexpected split control message for {expected}")
            return message
        if not optional:
            raise RuntimeError(f"split control timed out waiting for {expected}")
        return None

    def poll(self):
        try:
            return self.messages.get_nowait()
        except Empty:
            return None


class ForwardedWorker:
    """Liveness proxy for the handshake. Deliberately has no local PID."""

    def __init__(self, mailbox):
        self.mailbox = mailbox

    def poll(self):
        return 1 if self.mailbox.closed.is_set() else None


def clock_probe_frames(receive, output, phase, samples):
    deadline = time.monotonic() + split_bot.CLOCK_PROBE_SECONDS
    for index in range(split_bot.CLOCK_PROBES):
        sent = time.time_ns()
        send(output, kind="bot-clock-probe", phase=phase, index=index)
        reply = receive("bot-clock-sample", deadline=deadline)
        received = time.time_ns()
        if (reply.get("phase") != phase or type(reply.get("index")) is not int or reply["index"] != index):
            raise ValueError("unexpected Bot clock sample")
        samples.append([sent, reply["mac_unix_ns"], received])


def answer_clock_probes(mailbox, channel, check, phase, stamps):
    deadline = time.monotonic() + split_bot.CLOCK_PROBE_SECONDS
    for index in range(split_bot.CLOCK_PROBES):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError("Bot clock probe deadline expired")
        request = mailbox.receive("bot-clock-probe", timeout=remaining, check=check)
        if (request.get("phase") != phase or type(request.get("index")) is not int or
                request["index"] != index):
            raise ValueError("unexpected Bot clock probe")
        stamps.append(time.time_ns())
        send(channel, kind="bot-clock-sample", phase=phase, index=index, mac_unix_ns=stamps[-1])


def selected_probe(samples, choice):
    if choice is None:
        return None
    if type(choice) is not int or not 0 <= choice < len(samples):
        raise ValueError("invalid Bot clock sample selection")
    return samples[choice]


def paired_clock():
    return [time.monotonic_ns(), time.time_ns(), time.monotonic_ns()]


CAUSAL_CUT_ADVANCES_NS = (1_600_000_000, 1_000_000_000, 400_000_000)


def send_causal_probe(output, phase, seq):
    sent = time.monotonic_ns()
    send(output, kind="bot-causal-probe", phase=phase, seq=seq)
    return sent


def causal_sample(reply, phase, seq, sent):
    received = time.monotonic_ns()
    if reply.get("phase") != phase or type(reply.get("seq")) is not int or reply["seq"] != seq:
        raise ValueError("unexpected causal clock reply")
    return {"seq": seq, "win_sent_mono_ns": sent, "win_recv_mono_ns": received, "mac": reply["mac"]}


def validate_causal_probe(request, phase, seq):
    if (request.get("kind") != "bot-causal-probe" or request.get("phase") != phase or
            type(request.get("seq")) is not int or request["seq"] != seq):
        raise ValueError("unexpected causal clock probe")


def answer_causal_probe(request, output, phase, seq):
    validate_causal_probe(request, phase, seq)
    stamp = paired_clock()
    send(output, kind="bot-causal-sample", phase=phase, seq=seq, mac=stamp)
    return stamp


def receive_causal_result(receive, output, geometry, duration_ns):
    start = geometry["start_notice"]["win_mono_ns"]
    for seq, advance in enumerate(CAUSAL_CUT_ADVANCES_NS):
        due = start + duration_ns - advance
        message = receive("bot-result", deadline=due / 1_000_000_000, optional=True)
        if message is not None:
            return message
        sent = send_causal_probe(output, "cut", seq)
        reply = receive(("bot-result", "bot-causal-sample"))
        if reply["kind"] == "bot-result":
            return reply
        geometry["cut"].append(causal_sample(reply, "cut", seq, sent))
    return receive("bot-result")


def causal_sample_window(proof, raw):
    from split_causal_clock import verify_window

    evidence = verify_window(proof, raw["workload_started_unix_ns"], raw["workload_ended_unix_ns"])
    return SampleWindow(tuple(evidence["guaranteed_monotonic_ns"]), tuple(evidence["possible_monotonic_ns"]),
                        proof["start_notice"]["win_wall_ns"])


class WindowsWorkers:
    def __init__(self, ports, mailbox, output, *, etcd_native_kv=False, mac_bot_causal_clock=False):
        self.ports, self.mailbox, self.output = ports, mailbox, output
        self.workers, self.phases = {}, {}
        self.config_sha = None
        self.config = None
        self.bot = None
        self.etcd_native_kv = etcd_native_kv
        self.mac_bot_causal_clock = mac_bot_causal_clock
        self.sample_window = None
        self.clock_issue = None

    @property
    def runs_mac_bot(self):
        return self.ports.mac_bot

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
             persistent_samplers=self.ports.persistent_samplers, t_edges=self.ports.t_edges,
             mac_bot=self.ports.mac_bot)
        reply = self.mailbox.receive("launched", timeout=60)
        if (reply.get("sha256") != self.config_sha or reply.get("worker_placement") != self.ports.worker_placement
                or reply.get("persistent_samplers", False) is not self.ports.persistent_samplers
                or reply.get("t_edges", False) is not self.ports.t_edges
                or reply.get("mac_bot", False) is not self.ports.mac_bot):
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

    def run_mac_bot(self, command, marker, timeout, process_ms, dest, result, log):
        if not self.runs_mac_bot or self.bot is not None or process_ms != 2000:
            raise ValueError("Mac Bot does not match the fixed launch or sampling cadence")
        mesh_view = {}
        if self.etcd_native_kv:
            _, proof = native_kv_bot_mesh(self.config.read_bytes(), self.config_sha)
            mesh_view["mesh_view"] = proof
        argv = split_bot.portable_args(command)
        process_deadline = time.monotonic() + timeout + 12

        def receive(kind, *, deadline=process_deadline, optional=False):
            remaining = min(deadline, process_deadline) - time.monotonic()
            if remaining <= 0:
                if optional and deadline < process_deadline:
                    return None
                raise RuntimeError("Mac Bot control result exceeded its process/evidence budget")
            return self.mailbox.receive(kind, timeout=remaining, check=self.check,
                                        **({"optional": True} if optional else {}))

        causal = self.mac_bot_causal_clock
        geometry = {"before": [], "cut": [], "start_notice": None, "result_notice": None}
        before, after = [], []
        self.bot = ({"causal_clock": geometry} if causal else
                    {"clock": [None, None], "clock_probes": {"before": before, "after": after}})
        send(self.output, kind="bot-start", argv=argv, timeout=timeout, process_sample_ms=process_ms,
             **({"causal_clock": True} if causal else {}))
        receive("bot-clock-ready")
        if causal:
            deadline = time.monotonic() + split_bot.CLOCK_PROBE_SECONDS
            for seq in range(split_bot.CLOCK_PROBES):
                sent = send_causal_probe(self.output, "before", seq)
                reply = receive("bot-causal-sample", deadline=deadline)
                geometry["before"].append(causal_sample(reply, "before", seq, sent))
            send(self.output, kind="bot-go")
        else:
            clock_probe_frames(receive, self.output, "before", before)
            first = split_bot.clock_choice(before)
            self.bot["clock"][0] = selected_probe(before, first)
            send(self.output, kind="bot-go", clock_index=first)
            if first is None:
                raise RuntimeError(f"{split_bot.CLOCK_ERROR} before workload")
        notice = receive("bot-window")
        start = notice["marker_unix_ns"]
        if start is not None and (type(start) is not int or not 0 < start < 1 << 63):
            raise ValueError("invalid relayed Mac Bot marker")
        if start is not None:
            if causal:
                relay_ns, relay_mono = time.time_ns(), time.monotonic_ns()
                geometry["start_notice"] = {"win_wall_ns": relay_ns, "win_mono_ns": relay_mono,
                                            "mac_marker_ns": start, "mac_pair": notice["mac_pair"]}
            # In causal mode this only starts the local collector, and the
            # original Mac marker stays attached to the immutable Bot receipt.
            with marker.open("xb") as file:
                file.write(f"{relay_ns if causal else start}\n".encode("ascii"))
        if not causal:
            relay_ns = time.time_ns()
        if causal and start is not None:
            seconds = int(argv[argv.index("-duration") + 1].removesuffix("s"))
            message = receive_causal_result(receive, self.output, geometry, seconds * 1_000_000_000)
        else:
            message = receive("bot-result")
        if causal:
            geometry["result_notice"] = {"win_wall_ns": time.time_ns(), "win_mono_ns": time.monotonic_ns(),
                                         "mac_pair": message["mac_pair"]}
        receipt = split_bot.validate_receipt(message["bot"], argv, start)
        split_bot.receive_artifacts(dest, receipt["artifacts"], receive)
        result.write((dest / split_bot.ARTIFACTS[0]).read_text(encoding="utf-8"))
        log.write((dest / split_bot.ARTIFACTS[1]).read_text(encoding="utf-8"))
        self.bot.update(receipt=receipt, **mesh_view)
        if causal:
            send(self.output, kind="bot-causal-finish")
            try:
                self.sample_window = causal_sample_window(geometry, wal.read(dest / split_bot.ARTIFACTS[0]))
            except (ArithmeticError, KeyError, TypeError, ValueError) as error:
                self.clock_issue = str(error)
        else:
            self.bot["marker_relay_ns"] = relay_ns
            clock_probe_frames(receive, self.output, "after", after)
            last = split_bot.clock_choice(after)
            self.bot["clock"][1] = selected_probe(after, last)
            send(self.output, kind="bot-clock-finish", clock_index=last)
        return receipt["exit_code"], receipt["timed_out"]

    def validate_bot_clock(self):
        if self.mac_bot_causal_clock:
            if self.sample_window is None:
                raise RuntimeError(self.clock_issue or "causal Bot clock window was not verified")
            return
        if self.bot["clock"][1] is None:
            raise RuntimeError(f"{split_bot.CLOCK_ERROR} after workload")

    def finish(self, output, status, sampler_counts, mode, *, mac_bot_guard_hints16k=False):
        windows.write(output / WINDOWS_MANIFEST, {
            "host": host_identity(), "ports": self.ports.numbers, "shared_config_sha256": self.config_sha,
            "worker_placement": self.ports.worker_placement,
            "phases": self.phases, "capacity_exit": status, "mode": mode,
            "persistent_samplers": self.ports.persistent_samplers, "t_edges": self.ports.t_edges,
            **({COUNTS_FIELD: sampler_counts} if self.ports.persistent_samplers else {}),
            **({"mac_bot": self.bot, "bot_tool_sha256": windows.sha(Path(split_bot.__file__))}
               if self.runs_mac_bot else {}),
            **({"mac_bot_guard_hints16k": True} if mac_bot_guard_hints16k else {}),
            **({"mac_bot_causal_clock": True} if self.mac_bot_causal_clock else {}),
            "cleanup": {f"node-{i}": worker.poll() for i, worker in self.workers.items()},
            "tool_sha256": windows.sha(Path(__file__)),
        })


def mac_executable(path, command="worldd", *, etcd_native_kv=False, mac_bot_guard_hints16k=False):
    if mac_bot_guard_hints16k and command != "bot":
        raise ValueError("16K guarded route hints apply only to the Mac Bot")
    with path.open("rb") as stream:
        header = stream.read(8)
        if header != struct.pack("<II", 0xFEEDFACF, 0x0100000C):
            raise ValueError(f"expected Darwin arm64 Mach-O {command}")
        if not 0 < path.stat().st_size <= 100 << 20:
            raise ValueError(f"{command} binary exceeds size bound")
        image = stream.read()
    revision = windows.KV_COMMIT if command == "worldd" and etcd_native_kv else windows.COMMIT
    if mac_bot_guard_hints16k:
        revision = windows.GUARD_HINTS16K_BOT_COMMIT
        digest = sha256(header)
        digest.update(image)
        if digest.hexdigest() != windows.GUARD_HINTS16K_BOT_SHA256:
            raise ValueError("Mac Bot does not match the pinned 16K executable hash")
    fields = [f"path\tdistributed_world_engine/cmd/{command}\n", "build\tGOOS=darwin\n",
              "build\tGOARCH=arm64\n", "build\tCGO_ENABLED=0\n",
              f"build\tvcs.revision={revision}\n", "build\tvcs.modified=false\n"]
    if not all(field.encode() in image for field in fields) or b"go1.27.1" not in image:
        raise ValueError(f"Mac {command} does not match the fixture's clean Go 1.27.1 source revision")
    if command == "worldd" and etcd_native_kv:
        windows.validate_tagged_kv(image)


class MacWorkers:
    def __init__(self, ports, output, binary, services, private, *, etcd_native_kv=False, mac_bot_causal_clock=False):
        self.ports, self.output, self.binary, self.services = ports, output, binary, services
        self.config = private / "mesh.json"
        self.workers, self.phases = {}, {}
        self.config_sha = None
        self.stopping = False
        self.bot = None
        self.etcd_native_kv = etcd_native_kv
        self.mac_bot_causal_clock = mac_bot_causal_clock

    def launch(self, message):
        if message.get("worker_placement") != self.ports.worker_placement:
            raise ValueError("Windows launch does not match the selected Worker placement")
        if message.get("persistent_samplers", False) is not self.ports.persistent_samplers:
            raise ValueError("Windows launch does not match the selected sampler transport")
        if message.get("mac_bot", False) is not self.ports.mac_bot:
            raise ValueError("Windows launch does not match the selected Bot host")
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

    def run_bot(self, binary, mode, mailbox, channel, check):
        message = mailbox.receive("bot-start", timeout=45, check=check)
        causal = self.mac_bot_causal_clock
        if message.get("causal_clock", False) is not causal:
            raise ValueError("Mac and Windows Bot selected different clock proof modes")
        _, arm = windows.plan(mode, self.output, worker_group=True, persistent_samplers=True)
        fixed_argv = arm["argv"]
        for field, flag in (("timeout", "--timeout"), ("process_sample_ms", "--process-sample-ms")):
            if type(message[field]) is not int or message[field] != int(fixed_argv[fixed_argv.index(flag) + 1]):
                raise ValueError(f"Mac Bot launch changed fixed {field}")
        if message["argv"] != split_bot.fixed_bot_args(fixed_argv, self.ports.worlds()):
            raise ValueError("delegated Bot argv differs from the fixed MMO offer")
        marker = self.config.parent / "workload-start"
        bot_config = self.config
        mesh_view = {}
        if self.etcd_native_kv:
            projected, proof = native_kv_bot_mesh(self.config.read_bytes(), self.config_sha)
            bot_config = self.config.with_name("bot-mesh.json")
            fd = os.open(bot_config, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, "wb") as file:
                file.write(projected)
            mesh_view["mesh_view"] = proof
        command = split_bot.local_command(binary, message["argv"], bot_config, marker, self.ports.worlds())
        before, after = [], []
        geometry = {"before": [], "cut": [], "start_notice": None, "result_notice": None}
        self.bot = ({"causal_clock": geometry} if causal else
                    {"clock": [None, None], "clock_probes": {"before": before, "after": after}})
        send(channel, kind="bot-clock-ready")
        if causal:
            for seq in range(split_bot.CLOCK_PROBES):
                request = mailbox.receive("bot-causal-probe", timeout=split_bot.CLOCK_PROBE_SECONDS, check=check)
                geometry["before"].append(answer_causal_probe(request, channel, "before", seq))
            mailbox.receive("bot-go", timeout=10, check=check)
        else:
            answer_clock_probes(mailbox, channel, check, "before", before)
            choice = mailbox.receive("bot-go", timeout=10, check=check)["clock_index"]
            self.bot["clock"][0] = selected_probe(before, choice)
            if choice is None:
                raise RuntimeError(f"{split_bot.CLOCK_ERROR} before workload")
        marker_ns = None

        def observe_marker():
            nonlocal marker_ns
            check()
            if marker_ns is None:
                marker_ns = split_bot.read_marker(marker)
                if marker_ns is not None:
                    stamp = {}
                    if causal:
                        geometry["start_notice"] = paired_clock()
                        stamp["mac_pair"] = geometry["start_notice"]
                    send(channel, kind="bot-window", marker_unix_ns=marker_ns, **stamp)
            if causal and marker_ns is not None and (request := mailbox.poll()) is not None:
                seq = len(geometry["cut"])
                if seq >= len(CAUSAL_CUT_ADVANCES_NS):
                    raise ValueError("too many causal clock cuts")
                geometry["cut"].append(answer_causal_probe(request, channel, "cut", seq))

        paths = [self.output / name for name in split_bot.ARTIFACTS]
        with paths[0].open("xb") as result, paths[1].open("xb") as log:
            child = subprocess.Popen(command, cwd=capacity.ROOT, stdout=result, stderr=log,
                                     **capacity.role_env_options(4))
            try:
                targets = [ResourceTarget("bot", "bot", child)]
                with collect_resources(marker, targets, 0, message["process_sample_ms"]) as capture:
                    options = {"check_interval": 0.05} if causal else {}
                    status, timed_out = capacity.wait_sampled_bot(child, message["timeout"], check=observe_marker, **options)
                    if causal:
                        geometry["result_notice"] = paired_clock()
            finally:
                stop_owned(child)
        if self.etcd_native_kv and windows.sha(bot_config) != proof["bot_config_sha256"]:
            raise ValueError("native KV Bot mesh changed during the workload")
        if marker_ns is None:
            send(channel, kind="bot-window", marker_unix_ns=None)
        try:
            report = windows.wal.read(paths[0])
        except ValueError:
            report = {}
        args = SimpleNamespace(profile_worker=None, worker_gomaxprocs=None, etcd_gomaxprocs=None, bot_gomaxprocs=4)
        write_resource_observation(self.output, capture, report, "mmo", args)
        artifacts = split_bot.artifact_info(self.output)
        receipt = {"argv": message["argv"], "marker_unix_ns": marker_ns, "pid": child.pid,
                   "exit_code": status, "timed_out": timed_out, "artifacts": artifacts}
        stamp = {}
        if causal:
            stamp["mac_pair"] = geometry["result_notice"]
        send(channel, kind="bot-result", bot=receipt, **stamp)
        split_bot.send_artifacts(self.output, artifacts, lambda **frame: send(channel, **frame))
        self.bot.update(receipt=receipt, binary_sha256=windows.sha(binary), **mesh_view)
        if causal:
            finished = mailbox.receive(("bot-causal-finish", "bot-causal-probe"), timeout=10, check=check)
            if finished["kind"] == "bot-causal-probe":
                # The Windows cut may have crossed the native Bot result.
                # A request without an in-window echo contributes no proof.
                validate_causal_probe(finished, "cut", len(geometry["cut"]))
                mailbox.receive("bot-causal-finish", timeout=10, check=check)
        else:
            answer_clock_probes(mailbox, channel, check, "after", after)
            choice = mailbox.receive("bot-clock-finish", timeout=10, check=check)["clock_index"]
            self.bot["clock"][1] = selected_probe(after, choice)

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


def external_wal_options(args):
    options = {flag: True for flag in ("storage_on_i", "wal_on_h") if getattr(args, flag, False)}
    wal.require(len(options) <= 1, "choose a single external WAL placement")
    return options


def native_kv_options(args, storage):
    if not getattr(args, "etcd_native_kv", False):
        return {}
    wal.require(storage.get("wal_on_h") is True, "native etcd KV requires the H-WAL T-edge fixture")
    return {"etcd_native_kv": True}


def mac_bot_hint_options(args, mac_bot, native_kv):
    if not getattr(args, "mac_bot_guard_hints16k", False):
        return {}
    wal.require(mac_bot and native_kv.get("etcd_native_kv") is True,
                "16K Bot requires the native KV H-WAL Mac Bot fixture")
    return {"mac_bot_guard_hints16k": True}


def compaction_sleep_options(args, storage):
    if not getattr(args, "compaction_sleep_5ms", False):
        return {}
    wal.require(storage.get("wal_on_h") is True, "5 ms compaction sleep requires the H-WAL Mac Bot fixture")
    return {"compaction_sleep_5ms": True}


def causal_clock_options(args, bot_hints, sleep):
    if not getattr(args, "mac_bot_causal_clock", False):
        return {}
    wal.require(bot_hints.get("mac_bot_guard_hints16k") is True and not sleep,
                "causal clock evidence requires the Mac 16K Bot and native H-WAL fixture at 10 ms")
    return {"mac_bot_causal_clock": True}


def validate_external_wal(ports, output, backend_root):
    wal.require(ports.mac_bot and ports.worker_placement == MAC_SIX and ports.t_edges and ports.persistent_samplers,
                "external WAL storage requires the native Mac Bot, mac-six, T-edge mode and persistent samplers")
    wal.require(backend_root is None, "external WAL storage derives its own backend root")
    windows.placement.i_storage_roots(output)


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
    if ports.mac_bot:
        command.append("--mac-bot")
    if args.windows_backend_root:
        command.extend(("--backend-root", args.windows_backend_root))
    storage = external_wal_options(args)
    if storage:
        validate_external_wal(ports, args.windows_output, args.windows_backend_root)
        command.extend("--" + flag.replace("_", "-") for flag in storage)
    native_kv = native_kv_options(args, storage)
    if native_kv:
        command.append("--etcd-native-kv")
    bot_hints = mac_bot_hint_options(args, ports.mac_bot, native_kv)
    if bot_hints:
        command.append("--mac-bot-guard-hints16k")
    sleep = compaction_sleep_options(args, storage)
    if sleep:
        command.append("--compaction-sleep-5ms")
    if causal_clock_options(args, bot_hints, sleep):
        command.append("--mac-bot-causal-clock")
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
                  args.persistent_samplers, args.mode in windows.T_EDGE_MODES, args.mac_bot)
    root = args.output.resolve()
    if os.path.lexists(args.output):
        raise ValueError("use a fresh Windows evidence path")
    storage = external_wal_options(args)
    native_kv = native_kv_options(args, storage)
    bot_hints = mac_bot_hint_options(args, ports.mac_bot, native_kv)
    sleep = compaction_sleep_options(args, storage)
    causal_clock = causal_clock_options(args, bot_hints, sleep)
    if storage:
        validate_external_wal(ports, root, args.backend_root)
    group = WindowsWorkers(ports, Mailbox(sys.stdin), sys.stdout, **native_kv, **causal_clock)
    value = 1
    try:
        value = windows.run(args.mode, root, args.worldd, args.bot, args.etcd_zip, args.backend_root,
                            worker_group=group, persistent_samplers=ports.persistent_samplers,
                            **storage, **native_kv, **sleep)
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
            group.finish(root, value, summary.get(COUNTS_FIELD), args.mode, **bot_hints)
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
                  args.worker_placement, args.persistent_samplers, args.mode in windows.T_EDGE_MODES, bool(args.mac_bot))
    storage = external_wal_options(args)
    native_kv = native_kv_options(args, storage)
    bot_hints = mac_bot_hint_options(args, ports.mac_bot, native_kv)
    sleep = compaction_sleep_options(args, storage)
    causal_clock = causal_clock_options(args, bot_hints, sleep)
    if storage:
        validate_external_wal(ports, args.windows_output, args.windows_backend_root)
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    binary = output / "worldd"
    shutil.copy2(args.worldd.resolve(strict=True), binary)
    mac_executable(binary, **native_kv)
    kv_build = {}
    if native_kv:
        receipt = output / windows.KV_BUILD_RECEIPT
        shutil.copyfile(args.worldd.with_name(windows.KV_BUILD_RECEIPT), receipt)
        kv_build = windows.native_kv_build(receipt, binary, "darwin/arm64")
    bot = None
    if ports.mac_bot:
        bot = output / "bot"
        shutil.copy2(args.mac_bot.resolve(strict=True), bot)
        mac_executable(bot, "bot", **bot_hints)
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
            group = MacWorkers(ports, output, binary, worker_logs, private, **native_kv, **causal_clock)
            # Unwind Workers first, including when launch or a capture fails.
            services.callback(group.stop)

            def check():
                group.check()
                if any(process.poll() is not None for process in tunnels.values()):
                    raise RuntimeError("a pinned SSH forwarding transport exited")

            group.launch(mailbox.receive("launch", timeout=120, check=check))
            send(control.stdin, kind="launched", sha256=group.config_sha, worker_placement=ports.worker_placement,
                 persistent_samplers=ports.persistent_samplers, t_edges=ports.t_edges, mac_bot=ports.mac_bot)
            mailbox.receive("before", timeout=45, check=check)
            group.acknowledge_capture("before", tunnels, control.stdin)
            if bot is not None:
                def check_bot():
                    check()
                    if mailbox.closed.is_set():
                        raise RuntimeError("Windows controller disconnected during the Mac Bot run")

                group.run_bot(bot, args.mode, mailbox, control.stdin, check_bot)
            mailbox.receive("after", timeout=3150 if bot is None else 45, check=check)
            group.acknowledge_capture("after", tunnels, control.stdin)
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
                **({"mac_bot": group.bot, "bot_tool_sha256": windows.sha(Path(split_bot.__file__))}
                   if ports.mac_bot else {}),
                "windows_output": args.windows_output, "mode": args.mode, "capacity_exit": status,
                "windows_backend_split": args.windows_backend_root is not None,
                **storage, **native_kv, **kv_build, **sleep, **bot_hints, **causal_clock,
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


def verify_placement(mac_root, windows_root, mac, win, worker_placement=DEFAULT_PLACEMENT, *, t_edges=False,
                     mac_bot=False, etcd_native_kv=False):
    wal.require(("mac_bot" in mac) is ("mac_bot" in win) is mac_bot,
                "host evidence does not match the selected Bot host")
    wal.require(mac.get("t_edges", False) is win.get("t_edges", False) is t_edges,
                "host evidence did not select the expected T-edge layout")
    wal.require(mac.get("worker_placement") == win.get("worker_placement") == worker_placement,
                "evidence does not match the selected Worker placement")
    wal.require(mac["host"]["system"] == "Darwin" and mac["host"]["machine"] == "arm64" and
                win["host"]["system"] == "Windows" and win["host"]["machine"] == "amd64" and
                mac["host"]["id"] != win["host"]["id"] and
                all(re.fullmatch(r"[0-9a-f]{64}", host["id"]) for host in (mac["host"], win["host"])),
                "host evidence does not identify separate native Darwin arm64 and Windows amd64 Workers")
    ports = Ports(tuple(mac["ports"]), worker_placement, mac.get("persistent_samplers", False), t_edges, mac_bot)
    config_hash = mac["shared_config_sha256"]
    scripts = windows.sha(Path(__file__))
    mac_executable(mac_root / "worldd", etcd_native_kv=etcd_native_kv)
    build = wal.read(windows_root / "build.json")
    if etcd_native_kv:
        kv_build = windows.native_kv_build(mac_root / windows.KV_BUILD_RECEIPT, mac_root / "worldd", "darwin/arm64")
        wal.require(all(mac.get(field) == build.get(field) == value for field, value in kv_build.items()),
                    "both hosts must use the same pinned dual-architecture native KV build receipt")
    else:
        kv_build = {}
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
    local_bots = [] if mac_bot else ["bot"]
    wal.require(local_targets == {name: row["pid"] for name, row in win["phases"]["before"]["workers"].items()} and
                len(targets) == len(ports.windows_workers) + MEMBERS + len(local_bots) and
                len({row["pid"] for row in targets}) == len(targets) and
                set(registered_etcd) == set(VOTER_KEYS) and all(type(row["pid"]) is int and row["pid"] > 0 for row in targets) and
                [row["name"] for row in targets if row["role"] == "bot"] == local_bots,
                "Windows sampling used a forwarded Worker or missed an actual local process")
    if worker_placement == MAC_SIX:
        verify_windows_process_identities(case / "resource-samples.jsonl", targets)
    saved = wal.read(arm / "command.json")
    reported_root = PureWindowsPath(saved[saved.index("--output") + 1]).parent.parent
    status = int((arm / "capacity.exit").read_text())
    wal.require(reported_root == PureWindowsPath(mac["windows_output"]) and
                status == mac["capacity_exit"] == win["capacity_exit"],
                "Mac and Windows evidence belongs to a different fixture or exit status")
    result = {"cluster_id": membership["cluster_id"], "worker_placement": worker_placement, **kv_build,
              "workers": {"mac": mac["phases"]["before"]["workers"], "windows": win["phases"]["before"]["workers"]}}
    if worker_placement == MAC_SIX:
        result["role_counts"] = {"mac_workers": len(result["workers"]["mac"]),
                                 "windows_workers": len(local_targets), "windows_voters": len(registered_etcd),
                                 "windows_bots": sum(row["role"] == "bot" for row in targets)}
        if mac_bot:
            result["role_counts"]["mac_bots"] = 1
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


def verify_mac_bot(mac_root, case, mac, win, mode, *, mac_bot_guard_hints16k=False, sample_window=None):
    executable = mac_root / "bot"
    mac_executable(executable, "bot", mac_bot_guard_hints16k=mac_bot_guard_hints16k)
    expected_commit = windows.GUARD_HINTS16K_BOT_COMMIT if mac_bot_guard_hints16k else windows.COMMIT
    native, relayed = mac["mac_bot"], win["mac_bot"]
    helper = windows.sha(Path(split_bot.__file__))
    wal.require(mac["bot_tool_sha256"] == win["bot_tool_sha256"] == helper and
                native["binary_sha256"] == windows.sha(executable) and native["receipt"] == relayed["receipt"],
                "Mac Bot source, launch or delivery receipt differs")
    mesh_view = {}
    if mac.get("etcd_native_kv") is True:
        proof = native.get("mesh_view")
        wal.require(isinstance(proof, dict) and proof == relayed.get("mesh_view") and
                    proof.keys() == {"shared_config_sha256", "bot_config_sha256", "removed_fields"} and
                    proof["shared_config_sha256"] == mac["shared_config_sha256"] == win["shared_config_sha256"] and
                    re.fullmatch(r"[0-9a-f]{64}", proof["bot_config_sha256"]) and
                    proof["bot_config_sha256"] != proof["shared_config_sha256"] and
                    proof["removed_fields"] == ["etcd_native_kv"],
                    "native KV Bot mesh proof differs between the Worker configuration and private Bot view")
        mesh_view["mesh_view"] = proof
    else:
        wal.require("mesh_view" not in native and "mesh_view" not in relayed,
                    "Bot mesh projection requires explicit native KV")
    receipt = native["receipt"]
    ports = Ports(tuple(mac["ports"]), MAC_SIX, True, True, True)
    _, offer = windows.plan(mode, mac_root, worker_group=True, persistent_samplers=True)
    expected = split_bot.fixed_bot_args(offer["argv"], ports.worlds())
    raw = wal.read(mac_root / split_bot.ARTIFACTS[0])
    start, end = raw["workload_started_unix_ns"], raw["workload_ended_unix_ns"]
    split_bot.validate_receipt(receipt, expected, start)
    checked = wal.read(case / "report.json")
    wal.require(all(checked.get(key) == value for key, value in raw.items()) and
                raw["os"] == "darwin" and raw["architecture"] == "arm64" and raw["git_commit"] == expected_commit and
                raw["git_modified"] is False and raw["go_version"] == "go1.27.1" and raw["gomaxprocs"] == 4 and
                (checked.get("bot_process_timed_out", False) is receipt["timed_out"]),
                "Windows report did not preserve the native Mac Bot report")
    wal.require(split_bot.artifact_info(mac_root) == split_bot.artifact_info(case) == receipt["artifacts"],
                "Mac Bot raw report or stderr did not reach Windows unchanged")
    if sample_window is None:
        phases = ("before", "after")
        samples = relayed["clock_probes"]
        native_stamps = native["clock_probes"]
        wal.require(samples.keys() == native_stamps.keys() == set(phases), "incomplete Bot clock samples")
        choices = [split_bot.clock_choice(samples[phase]) for phase in phases]
        wal.require(None not in choices, split_bot.CLOCK_ERROR)
        first, last = [split_bot.clock_bounds(*samples[phase][index])
                       for phase, index in zip(phases, choices, strict=True)]
        wal.require(relayed["clock"] == [first, last] and native["clock"] == [first[1], last[1]] and
                    all(native_stamps[phase] == [sample[1] for sample in samples[phase]] for phase in phases),
                    "Mac and Windows Bot clock probes or selection differ")
        wal.require(samples["before"][-1][1] <= start < end <= samples["after"][0][1] and
                    samples["before"][-1][2] <= relayed["marker_relay_ns"] <= samples["after"][0][0] and
                    start - split_bot.MAX_CLOCK_SKEW_NS <= relayed["marker_relay_ns"] <= end,
                    "Mac Bot workload clock or relayed marker differs")
        clock = {"clock": relayed["clock"], "clock_probes": samples}
        windows_marker = start
    else:
        proof = relayed["causal_clock"]
        mac_echoes = {phase: [sample["mac"] for sample in proof[phase]] for phase in ("before", "cut")}
        mac_echoes.update({event: proof[event]["mac_pair"] for event in ("start_notice", "result_notice")})
        wal.require(native["causal_clock"] == mac_echoes and proof["start_notice"]["mac_marker_ns"] == start and
                    not any("clock" in side or "clock_probes" in side for side in (native, relayed)),
                    "Mac and Windows causal clock observations differ")
        clock = {"causal_clock": proof, "sample_window": sample_window.manifest()}
        windows_marker = sample_window.marker_unix_ns
    windows_sampling = wal.read(case / "resource-observation.json")
    wal.require(windows_sampling["marker_unix_ns"] == windows_marker, "Windows did not sample the relayed workload window")

    observation = wal.read(mac_root / "resource-observation.json")
    process = {"name": "bot", "role": "bot", "pid": receipt["pid"], "endpoint": None}
    wal.require(observation["status"] == "captured" and observation["host"]["system"] == "Darwin" and
                observation["host"]["machine"].lower() == "arm64" and observation["targets"] == [process] and
                observation["periods_ms"] == {"process": 2000} and observation["marker_unix_ns"] == start and
                (observation["workload_started_unix_ns"], observation["workload_ended_unix_ns"]) == (start, end) and
                observation["process_limits"]["bot"] == {"gomaxprocs": "4", "source": "override"} and
                receipt["pid"] not in {row["pid"] for row in mac["phases"]["before"]["workers"].values()},
                "Mac Bot process sampling is not bound to the native Bot PID and workload")
    sample_path = mac_root / "resource-samples.jsonl"
    mids = []
    for sample in wal.rows(sample_path):
        wal.require(sample["kind"] == "process" and "error" not in sample and not sample["missing"] and
                    wal.in_window(sample, start, end) and len(sample["processes"]) == 1,
                    "Mac Bot process sample is missing or outside its workload")
        entry = sample["processes"][0]
        wal.require(all(entry[field] == process[field] for field in ("name", "role", "pid")) and
                    all(type(entry[field]) is int and entry[field] >= 0 for field in ("cpu_time_ns", "rss_bytes")),
                    "Mac Bot process sample does not match the native Bot PID")
        mids.append(wal.midpoint(sample))
    wal.require(observation["coverage"]["process"] == {"bot": len(mids)} and len(mids) >= 2 and
                all(left < right for left, right in zip(mids, mids[1:])) and (mids[-1] - mids[0]) * 5 >= (end - start) * 4,
                "Mac Bot process sample coverage below 80%")
    return {"pid": receipt["pid"], "binary_sha256": native["binary_sha256"], **clock,
            "marker_unix_ns": start, "process_samples": len(mids), "exit_code": receipt["exit_code"],
            **mesh_view,
            "evidence_sha256": {name: windows.sha(mac_root / name) for name in (
                *split_bot.ARTIFACTS, "resource-observation.json", sample_path.name)}}


def verify(args):
    mac_root, windows_root = args.mac_evidence.resolve(strict=True), args.windows_evidence.resolve(strict=True)
    fixture = MAC_SIX_FIXTURE if args.worker_placement == MAC_SIX else FIXTURE
    result = {"fixture": fixture, "passed": False, "issues": []}
    storage_result = None
    try:
        mac, win = wal.read(mac_root / MAC_MANIFEST), wal.read(windows_root / WINDOWS_MANIFEST)
        mode = mac["mode"]
        wal.require(mode in MODES and type(mac["windows_backend_split"]) is bool, "invalid split mode")
        storage = external_wal_options(args)
        native_kv = native_kv_options(args, storage)
        sleep = compaction_sleep_options(args, storage)
        wal.require(all(mac.get(flag, False) is storage.get(flag, False) for flag in ("storage_on_i", "wal_on_h")),
                    "captured WAL placement differs from the verifier selection")
        wal.require(mac.get("etcd_native_kv", False) is bool(native_kv),
                    "captured KV transport differs from the verifier selection")
        wal.require(mac.get("compaction_sleep_5ms", False) is bool(sleep),
                    "captured compaction sleep differs from the verifier selection")
        selected = getattr(args, "mode", None)
        wal.require(selected == mode or (selected is None and mode not in windows.T_EDGE_MODES),
                    "captured mode differs from the explicitly selected verifier mode")
        if mode in windows.T_EDGE_MODES:
            wal.require(win.get("mode") == mode, "Windows evidence used a different T-edge mode")
        result["mode"] = mode
        persistent_samplers = args.persistent_samplers
        wal.require(mac.get("persistent_samplers", False) is win.get("persistent_samplers", False) is persistent_samplers,
                    "Mac and Windows sampler transport differs from the verifier selection")
        result["persistent_samplers"] = persistent_samplers
        mac_bot = getattr(args, "mac_bot", False)
        bot_hints = mac_bot_hint_options(args, mac_bot, native_kv)
        causal_clock = causal_clock_options(args, bot_hints, sleep)
        wal.require(mac.get("mac_bot_guard_hints16k", False) is win.get("mac_bot_guard_hints16k", False) is bool(bot_hints),
                    "Mac and Windows Bot hint bound differs from the verifier selection")
        wal.require(mac.get("mac_bot_causal_clock", False) is win.get("mac_bot_causal_clock", False) is bool(causal_clock),
                    "Mac and Windows Bot clock proof mode differs from the verifier selection")
        sample_window = None
        if causal_clock:
            raw = wal.read(mac_root / split_bot.ARTIFACTS[0])
            sample_window = causal_sample_window(win["mac_bot"]["causal_clock"], raw)
        if storage:
            wal.require(not mac["windows_backend_split"], "external WAL storage derives its own backend root")
            ports = Ports(tuple(mac["ports"]), args.worker_placement, persistent_samplers,
                          mode in windows.T_EDGE_MODES, mac_bot)
            validate_external_wal(ports, mac["windows_output"], None)
            result.update(storage | native_kv | sleep | bot_hints | causal_clock)
        result["placement"] = verify_placement(mac_root, windows_root, mac, win, args.worker_placement,
                                               t_edges=mode in windows.T_EDGE_MODES, mac_bot=mac_bot, **native_kv)
        if mac_bot:
            window = {"sample_window": sample_window} if sample_window is not None else {}
            result["mac_bot"] = verify_mac_bot(mac_root, windows_root / "mmo-20hz-8/capacity/mmo-8", mac, win, mode,
                                               **bot_hints, **window)
        storage_result = args.output.with_name(args.output.stem + "-windows-gates.json")
        native_status = windows.verify(mode, windows_root, storage_result,
                                       separate_backend=mac["windows_backend_split"], worker_group=True,
                                       persistent_samplers=persistent_samplers,
                                       **({"mac_bot": True} if mac_bot else {}), **storage, **native_kv, **sleep, **bot_hints,
                                       **({"sample_window": sample_window} if sample_window is not None else {}))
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
    mac.add_argument("--mac-bot", type=Path, help="native Darwin arm64 Bot for the mac-six T-edge fixture")
    native = actions.add_parser("windows", help="Windows-side control program started by the pinned launcher")
    native.add_argument("--mode", choices=MODES, required=True)
    native.add_argument("--ports", required=True)
    for option in ("output", "worldd", "bot", "etcd-zip"):
        native.add_argument(f"--{option}", type=Path, required=True)
    native.add_argument("--backend-root", type=Path)
    native.add_argument("--mac-bot", action="store_true")
    both = actions.add_parser("verify", help="recompute placement, quorum and capacity evidence offline")
    both.add_argument("--mode", choices=MODES, help="explicit fixture selection (required for T-edge evidence)")
    both.add_argument("--mac-bot", action="store_true", help="verify an explicitly delegated Darwin arm64 Bot")
    for option in ("mac-evidence", "windows-evidence", "output"):
        both.add_argument(f"--{option}", type=Path, required=True)
    for subcommand in (mac, native, both):
        subcommand.add_argument("--worker-placement", choices=WORKER_PLACEMENTS, default=DEFAULT_PLACEMENT,
                                help="fixed physical Worker assignment (mac-six requires a T-edge mode)")
        subcommand.add_argument("--persistent-samplers", action="store_true",
                                help="reuse HTTP connections in the two Windows workload metrics samplers")
        storage = subcommand.add_mutually_exclusive_group()
        storage.add_argument("--storage-on-i", action="store_true",
                             help="place WAL and backend in separate private I:/ roots with the native Mac Bot")
        storage.add_argument("--wal-on-h", action="store_true",
                             help="place WAL on the confirmed H:/ SSD and backend on I:/ with the native Mac Bot")
        subcommand.add_argument("--etcd-native-kv", action="store_true",
                                help="require the pinned tagged Workers in the H-WAL Mac Bot fixture")
        subcommand.add_argument("--mac-bot-guard-hints16k", action="store_true",
                                help="require the pinned 16K guarded route cache Bot in the native KV H-WAL fixture")
        subcommand.add_argument("--mac-bot-causal-clock", action="store_true",
                                help="verify the Windows sampler interval by causal exchanges with the pinned Mac 16K Bot")
        subcommand.add_argument("--compaction-sleep-5ms", action="store_true",
                                help="set the optional 5 ms etcd compaction interval in the H-WAL fixture")
    args = parser.parse_args(argv)
    return {"run": mac_run, "verify": verify, "windows": windows_run}[args.action](args)


if __name__ == "__main__":
    raise SystemExit(main())
