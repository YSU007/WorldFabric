#!/usr/bin/env python3
"""Verify a local HA Compose Worker loses only its authority bridge."""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass, field
import ipaddress
import json
import os
from pathlib import Path
import subprocess
import time
from uuid import uuid4

from remote_acceptance import AcceptanceHTTPStatus, request, save_json


ROOT = Path(__file__).resolve().parents[1]
STORES = ("store", "store-b", "store-c")
STORE_URLS = ",".join(f"http://{store}:2379" for store in STORES)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


@dataclass
class Fixture:
    project: str
    env: dict
    override: Path
    steps: list = field(default_factory=list)
    started: bool = False

    def run(self, label, command, *, check=True, timeout=30):
        try:
            done = subprocess.run(command, cwd=ROOT, env=self.env, capture_output=True, text=True,
                                  timeout=timeout, errors="replace")
        except subprocess.TimeoutExpired as err:
            self.steps.append({"label": label, "command": command, "timeout_seconds": timeout,
                               "stdout": (err.stdout or b"").decode(errors="replace"),
                               "stderr": (err.stderr or b"").decode(errors="replace")})
            raise
        self.steps.append({"label": label, "command": command, "exit_code": done.returncode,
                           "stdout": done.stdout, "stderr": done.stderr})
        if check and done.returncode != 0:
            raise RuntimeError(f"{label} exited with status {done.returncode}")
        return done

    def compose(self, label, *arguments, **options):
        files = [f"deployments/{layer}/compose.yaml" for layer in ("mesh", "authority", "ha")]
        command = ["docker", "compose", "--project-name", self.project]
        for filename in files:
            command.extend(("--file", filename))
        return self.run(label, [*command, "--file", str(self.override), *arguments], **options)

    def api(self, label, endpoint, path, *, token=None, body=None, status=200):
        try:
            raw = request(endpoint, path, token, body, timeout=8)
        except AcceptanceHTTPStatus as err:
            self.steps.append({"label": label, "endpoint": endpoint, "path": path, "http_status": err.status})
            if err.status != status:
                raise
            return None
        decoded = json.loads(raw)
        self.steps.append({"label": label, "endpoint": endpoint, "path": path, "http_status": 200,
                           "response": decoded})
        require(status == 200, f"{label} unexpectedly returned HTTP 200")
        return decoded

    def instance(self, label, service):
        container = self.compose(label + "-id", "ps", "-q", service).stdout.strip()
        require(container and container.isalnum(), f"{service} is missing a unique container ID")
        state = json.loads(self.run(label, ["docker", "inspect", container]).stdout)[0]
        return {
            "id": state["Id"], "pid": state["State"]["Pid"], "start": state["State"]["StartedAt"],
            "restart_count": state["RestartCount"], "running": state["State"]["Running"],
            "addresses": {name: config["IPAddress"] for name, config in state["NetworkSettings"]["Networks"].items()},
        }

    def probe(self, phase, peers, *, isolated):
        reachable = {}
        for service, address in peers.items():
            done = self.compose(f"{phase}-west-to-{service}", "exec", "-T", "west", "wget", "-T", "2",
                                "-O", "/dev/null", f"http://{address}:2379/readyz", check=False, timeout=7)
            reachable[service] = done.returncode == 0
        for source, target in (("west", "east"), ("east", "west")):
            self.compose(f"{phase}-{source}-to-{target}", "exec", "-T", source, "wget", "-T", "2",
                         "-O", "/dev/null", f"http://{target}:8080/healthz", timeout=7)
        if isolated is not None:
            require(all(up != isolated for up in reachable.values()),
                    f"{phase}: West had unexpected voter reachability {reachable}")
        return reachable

    def voter_routes(self, operation, peers):
        for service, address in peers.items():
            self.compose(f"{operation}-west-route-{service}", "exec", "-T", "--user", "0", "west",
                         "ip", "route", operation, "blackhole", address + "/32")

    def inspect(self, label, config, entity, operation):
        return json.loads(self.compose(
            label, "exec", "-T", "east", "/usr/local/bin/worldctl", "inspect-operations",
            "-store", STORE_URLS, "-world", config["world"], "-space", config["space"],
            "-entity", str(entity), "-operation", "command:" + operation, "-timeout", "6s",
            timeout=10,
        ).stdout)


def point(x):
    return {"X": x, "Y": 0}


def move(entity, x, operation):
    return {"id": operation, "command": {"Target": entity, "Kind": 1, "Vector": point(x)}}


def require_applied(before, after, x, operation):
    receipts = after["receipts"]
    require(after["position"] == point(x) and after["version"] == before["version"] + 1
            and after["view_version"] == before["view_version"] + 1
            and all(after[key] == before[key] for key in ("node", "cell", "epoch"))
            and after["record_revision"] > before["record_revision"]
            and len(receipts) == 1 and receipts[0]["id"] == "command:" + operation
            and receipts[0]["found"] and receipts[0]["outcome"] == "applied"
            and receipts[0]["revision"] == after["record_revision"]
            and receipts[0]["owner"] == after["node"] and receipts[0]["epoch"] == after["epoch"]
            and receipts[0]["version"] == after["version"] and receipts[0]["view_version"] == after["view_version"],
            f"{operation} did not produce the expected atomic durable effect")


def wait_for_west(fixture, endpoint):
    deadline = time.monotonic() + 15
    while True:
        try:
            fixture.api("west-ready-after", endpoint, "/readyz")
            return
        except (AcceptanceHTTPStatus, OSError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.2)


def run_partition(fixture, config):
    topology = json.loads(fixture.compose("render-compose", "config", "--format", "json").stdout)
    bridge = topology["networks"]["authority-db"]
    db, app = bridge["name"], topology["networks"]["default"]["name"]
    services = topology["services"]
    resources = (*topology["networks"].values(), *topology["volumes"].values())
    require(all(item["name"].startswith(fixture.project + "_") and not item.get("external")
                for item in resources) and
            all(not (service.get("container_name") or service.get("network_mode") or service.get("privileged"))
                for service in services.values()),
            "Compose resources must belong to the disposable project")
    require(bridge["internal"] is True and
            all(set(services[store]["networks"]) == {"authority-db"} and not services[store].get("ports")
                for store in STORES) and all(set(services[worker]["networks"]) == {"default", "authority-db"}
                                           for worker in ("west", "east")),
            "Compose does not isolate all three stores on the authority bridge")

    fixture.started = True
    fixture.compose("start-local-fixture", "up", "--build", "--wait", "--wait-timeout", "45", timeout=300)
    west, east = ("http://" + fixture.compose("published-" + node, "port", node, "8080").stdout.strip()
                  for node in ("west", "east"))
    require(west != east and all(url.startswith("http://127.0.0.1:") and url.rsplit(":", 1)[1] != "0"
                                for url in (west, east)), "expected dynamic local Worker ports")
    initial = fixture.instance("west-before", "west")
    identities = {key: value for key, value in initial.items() if key != "addresses"}
    peers = {store: fixture.instance("peer-" + store, store)["addresses"][db] for store in STORES}
    require(len(set(peers.values())) == len(STORES) and all(ipaddress.ip_address(ip).version == 4
                                                            for ip in peers.values()),
            "expected three distinct authority-bridge addresses")
    members = json.loads(fixture.compose("three-voters", "exec", "-T", "store", "etcdctl",
                                        "--write-out=json", "member", "list").stdout)["members"]
    require(len(members) == len(STORES) and not any(member.get("isLearner") for member in members),
            "expected three voting members")
    fixture.probe("before", peers, isolated=False)
    fixture.api("west-ready-before", west, "/readyz")

    token = config["client_token"]
    west_entity = fixture.api("spawn-west", west, "/v1/spawn", token=token,
                              body={"Kind": "partition-witness", "Position": point(-8)})
    east_entity = fixture.api("spawn-east", east, "/v1/spawn", token=token,
                              body={"Kind": "partition-control", "Position": point(8)})
    require(west_entity["node"] == "west" and east_entity["node"] == "east", "unexpected initial ownership")
    west_id, east_id = west_entity["entity"], east_entity["entity"]
    blocked = move(west_id, -7, "west-cut")
    initial_west = fixture.inspect("west-record-before", config, west_id, blocked["id"])
    initial_east = fixture.inspect("east-record-before", config, east_id, "east-control")
    require(initial_west["position"] == point(-8) and not initial_west["receipts"][0]["found"],
            "initial West state or command receipt was inconsistent")

    fixture.run("disconnect-west-store-bridge", ["docker", "network", "disconnect", db, initial["id"]])
    cut = fixture.instance("west-cut", "west")
    require(cut.pop("addresses") == {app: initial["addresses"][app]} and cut == identities,
            "West did not stay in its original process on the application bridge")
    # Some local VM engines route between user-defined bridges. In that case
    # complete the cut with exact host routes in the detached Worker's namespace.
    detached = fixture.probe("detached", peers, isolated=None)
    needed_routes = any(detached.values())
    if needed_routes:
        fixture.voter_routes("add", peers)
        fixture.probe("cut", peers, isolated=True)
    fixture.api("west-health-cut", west, "/healthz")
    fixture.api("west-ready-cut", west, "/readyz", status=503)
    fixture.api("east-ready-cut", east, "/readyz")
    quorum = json.loads(fixture.compose("quorum-cut", "exec", "-T", "store", "etcdctl",
                                        "--endpoints=" + STORE_URLS, "--command-timeout=5s",
                                        "--write-out=json", "endpoint", "health").stdout)
    require(len(quorum) == len(STORES) and all(entry["health"] for entry in quorum),
            "West isolation damaged the healthy authority quorum")
    fixture.api("west-write-cut", west, "/v2/command", token=token, body=blocked, status=503)
    require(fixture.inspect("west-record-cut", config, west_id, blocked["id"]) == initial_west,
            "rejected West command changed the record or left a receipt")
    fixture.api("east-write-cut", east, "/v2/command", token=token, body=move(east_id, 9, "east-control"))
    require_applied(initial_east, fixture.inspect("east-record-cut", config, east_id, "east-control"),
                    9, "east-control")

    # The interface cannot be reattached while namespace host routes overlap
    # the bridge subnet. Verify canonical state again after both links recover.
    if needed_routes:
        fixture.voter_routes("del", peers)
    fixture.run("reconnect-west-store-bridge", ["docker", "network", "connect", "--alias", "west", db, initial["id"]])
    wait_for_west(fixture, west)
    after = fixture.instance("west-after", "west")
    require(set(after.pop("addresses")) == {app, db} and after == identities,
            "the application Worker restarted or did not rejoin the store bridge")
    fixture.probe("after", peers, isolated=False)
    require(fixture.inspect("west-record-before-retry", config, west_id, blocked["id"]) == initial_west,
            "the rejected command produced a delayed durable effect after reconnection")
    retry = fixture.api("west-retry-original-id", west, "/v2/command", token=token, body=blocked)
    require(retry == west_entity, "reconnection changed West entity authority")
    committed = fixture.inspect("west-record-retry", config, west_id, blocked["id"])
    require_applied(initial_west, committed, -7, blocked["id"])
    fixture.api("west-advance", west, "/v2/command", token=token, body=move(west_id, -6, "west-advance"))
    marker = fixture.inspect("west-record-advance", config, west_id, blocked["id"])
    require(marker["position"] == point(-6) and marker["receipts"] == committed["receipts"],
            "separate marker did not preserve the original receipt")
    fixture.api("west-replay-original-id", west, "/v2/command", token=token, body=blocked)
    require(fixture.inspect("west-record-replay", config, west_id, blocked["id"]) == marker,
            "replaying the original ID changed authoritative state")
    return {"west": west_entity, "east": east_entity, "west_container": identities, "authority_bridge": db,
            "authority_addresses": peers, "detached_voter_reachability": detached,
            "namespace_host_routes_used": needed_routes}


@contextmanager
def local_fixture(output):
    instance = uuid4().hex
    project = "dwe-cut-" + instance
    image = "dwe-compose-cut:" + instance
    mesh = output / "mesh.json"
    override = output / "compose.fixture.yaml"
    config = json.loads((ROOT / "deployments/mesh/config.json").read_text())
    config.update(world=project, secret=uuid4().hex, client_token=uuid4().hex)
    save_json(mesh, config)
    # Non-root Workers bind-mount this file from the private output directory.
    mesh.chmod(0o644)
    override.write_text("services:\n  west:\n    cap_add: [NET_ADMIN]\n")
    env = {**os.environ, "MESH_IMAGE": image, "MESH_CONFIG": str(mesh), "MESH_WEST_PORT": "0",
           "MESH_EAST_PORT": "0", "DWE_HA_CLUSTER_TOKEN": project, "COMPOSE_PROFILES": "",
           "BUILDX_CONFIG": str(output / "buildx")}
    fixture = Fixture(project, env, override)
    try:
        context = fixture.run("local-docker-context", ["docker", "context", "inspect", "--format",
                                                       "{{.Endpoints.docker.Host}}"]).stdout.strip()
        docker_host = context if env.get("DOCKER_CONTEXT") else (env.get("DOCKER_HOST") or context)
        require(docker_host.startswith("unix://"), "a local Docker Unix endpoint is required")
        try:
            yield fixture, config
        finally:
            if fixture.started:
                down = fixture.compose("cleanup-disposable-project", "down", "--volumes", "--timeout", "5", check=False)
                probe = fixture.run("check-disposable-image", ["docker", "image", "inspect", image], check=False)
                removed = "No such image" in probe.stderr
                if probe.returncode == 0:
                    removed = fixture.run("remove-disposable-image", ["docker", "image", "rm", image],
                                          check=False).returncode == 0
                require(down.returncode == 0 and removed, "could not clean every disposable Compose resource")
    finally:
        save_json(output / "steps.json", fixture.steps)
        mesh.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new private directory for evidence")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    summary = {"status": "failed", "scope": "local Docker bridge"}
    try:
        with local_fixture(output) as (fixture, config):
            summary["project"] = fixture.project
            summary["git_commit"] = fixture.run("source-git-revision", ["git", "rev-parse", "HEAD"]).stdout.strip()
            summary.update(run_partition(fixture, config))
        summary["status"] = "passed"
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as err:
        summary["error"] = str(err)
        parser.exit(1, f"compose partition: {err}. Evidence: {output}\n")
    finally:
        save_json(output / "partition.json", summary)
    print(output / "partition.json")


if __name__ == "__main__":
    main()
