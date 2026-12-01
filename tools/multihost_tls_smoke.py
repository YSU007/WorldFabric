#!/usr/bin/env python3
"""Exercise the shipped TLS roles on one disposable, internal Docker bridge."""

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from loaded_recovery_experiment import mount
from multihost_tls_fixture import stage
from remote_acceptance import save_json
from verify_gateway_recovery import verify_run
from wal_media_experiment import PYTHON


ROOT = Path(__file__).resolve().parents[1]
OWNER = "dwe.multihost-tls-fixture"
STORES = ("etcd-a", "etcd-b", "etcd-c")
SUBNETS = ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24")
PROBE = ("python3", "-B", "/tools/multihost_tls_probe.py")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(*args, timeout=25, **kwargs):
    done = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=timeout, **kwargs)
    if done.returncode:
        raise ValueError(f"{' '.join(args[:4])} exited {done.returncode}: {done.stderr[-1600:].strip()}")
    return done.stdout.strip()


def platform():
    context = run("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    host = context if os.environ.get("DOCKER_CONTEXT") else (os.environ.get("DOCKER_HOST") or context)
    require(host.startswith("unix://"), "a local Docker Unix socket is required")
    result = run("docker", "version", "--format", "{{.Server.Os}}/{{.Server.Arch}}")
    require(result in {"linux/amd64", "linux/arm64"}, "the fixture requires Docker Linux amd64 or arm64")
    run("docker", "image", "inspect", PYTHON, "--format", "{{.Id}}")
    return result


def build_bins(staging, etcd_dir, docker_platform, *, extra_commands=()):
    arch = docker_platform.partition("/")[2]
    binary = staging / "bin"
    binary.mkdir(mode=0o700)
    for name in ("etcd", "etcdctl"):
        vendor = etcd_dir / name
        require(vendor.is_file() and os.access(vendor, os.X_OK), f"provide the executable Linux {name}")
        shutil.copy2(vendor, binary / name)
    env = {**os.environ, "GOOS": "linux", "GOARCH": arch, "CGO_ENABLED": "0"}
    run("go", "build", "-trimpath", "-o", str(binary) + os.sep, "./cmd/worldd", "./cmd/gatewayd", "./cmd/worldctl",
        *extra_commands, env=env, timeout=120)
    return binary


class Bridge:
    def __init__(self, tag, docker_platform, binary):
        self.tag = tag
        self.platform = docker_platform
        self.binary = binary
        self.ids = {}
        self.network = None

    def create_network(self):
        for subnet in SUBNETS:
            candidate = subprocess.run(
                ["docker", "network", "create", "--internal", "--driver", "bridge", "--subnet", subnet,
                 "--label", f"{OWNER}={self.tag}", self.tag], capture_output=True, text=True, timeout=25,
            )
            if candidate.returncode == 0:
                self.network = candidate.stdout.strip()
                network = json.loads(run("docker", "network", "inspect", self.network, "--format", "{{json .}}"))
                require(network["Internal"] and network["Driver"] == "bridge" and network["Labels"].get(OWNER) == self.tag and
                        {entry["Subnet"] for entry in network["IPAM"]["Config"]} == {subnet},
                        "the fixture network is not an owned, IPv4-only internal bridge")
                return ipaddress.IPv4Network(subnet)
            if "overlap" not in candidate.stderr.lower():
                raise ValueError(f"create Docker bridge: {candidate.stderr[-1200:].strip()}")
        raise ValueError("all disposable test subnets overlap existing Docker networks")

    def start(self, name, alias, ip, argv, *, mounts=(), options=()):
        args = ["docker", "run", "--detach", "--pull", "never", "--platform", self.platform, "--name", self.tag + "-" + name,
                "--network", self.tag, "--network-alias", alias, "--ip", ip,
                "--label", f"{OWNER}={self.tag}", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--read-only",
                "--user", f"{os.getuid()}:{os.getgid()}", "--tmpfs", "/tmp:mode=1777,size=16m",
                "--mount", mount("bind", self.binary, "/fixture/bin", "readonly")]
        for bind in mounts:
            args.extend(("--mount", bind))
        cid = run(*args, *options, "--entrypoint", argv[0], PYTHON, *argv[1:])
        require(re.fullmatch(r"[0-9a-f]{64}", cid), f"{name} did not return a unique Docker container ID")
        self.ids[name] = cid

    def start_audit(self, subnet, scratch, *, extra_mounts=(), lifetime=300):
        alias, address = "audit.dwe.example", str(subnet.network_address + 40)
        self.start("audit", alias, address, ("/bin/sleep", str(lifetime)), mounts=(
            mount("bind", ROOT / "tools", "/tools", "readonly"), mount("bind", scratch / "audit", "/audit", "readonly"),
            *extra_mounts,
        ), options=("--env", "SSL_CERT_FILE=/audit/http-ca.pem", "--env", "PYTHONDONTWRITEBYTECODE=1"))
        return alias, address

    def start_roles(self, roles, scratch, *, restored_data=None):
        for role in roles:
            mounts = [mount("bind", role.config_dir, role.container_config, "readonly")]
            argv = ("/fixture/bin/" + Path(role.argv[0]).name, *role.argv[1:])
            if role.name in STORES:
                if restored_data is None:
                    data = scratch / (role.name + "-data")
                    data.mkdir(mode=0o700)
                else:
                    data = restored_data[role.name]
                    require((data / "member/snap/db").is_file() and (data / "member/wal").is_dir(),
                            f"{role.name} has no offline restored member data")
                mounts.append(mount("bind", data, "/var/lib/dwe-etcd"))
            self.start(role.name, role.alias, role.address, argv, mounts=mounts,
                       options=("--env-file", str(role.env_file)))

    def inspect(self, name):
        cid = self.ids[name]
        selector = ('{"id":{{json .Id}},"labels":{{json .Config.Labels}},"state":{{json .State}},'
                    '"network":{{json .NetworkSettings}}}')
        report = json.loads(run("docker", "container", "inspect", cid, "--format", selector))
        require(report["id"] == cid and report["labels"].get(OWNER) == self.tag, "container is outside the disposable fixture")
        return cid, report["state"], report["network"]

    def namespaces(self, expected):
        check = {}
        for name, (alias, ip) in expected.items():
            cid, state, network = self.inspect(name)
            require(state["Running"] and state["Pid"] > 0 and set(network["Networks"]) == {self.tag} and
                    not any((network.get("Ports") or {}).values()), f"{name} is not private on the fixture bridge")
            attached = network["Networks"][self.tag]
            require(attached["IPAddress"] == ip and alias in attached["Aliases"] and
                    attached["NetworkID"] == self.network and network["SandboxID"], f"{name} has unexpected network identity")
            namespace = run("docker", "exec", cid, "/usr/bin/readlink", "/proc/self/ns/net")
            require(re.fullmatch(r"net:\[\d+\]", namespace), f"{name} has no kernel network namespace evidence")
            check[name] = {"container_id": cid, "pid": state["Pid"], "address": ip, "alias": alias,
                           "sandbox_id": network["SandboxID"], "network_namespace": namespace}
        for key in ("container_id", "pid", "address", "sandbox_id", "network_namespace"):
            require(len({row[key] for row in check.values()}) == len(expected), f"fixture shares {key}")
        return check

    def kill(self, name):
        killed, = self.kill_many((name,))
        return killed

    def kill_many(self, names):
        require(names and len(names) == len(set(names)), "expected distinct fixture roles to kill")
        containers = {}
        for name in names:
            cid, state, _ = self.inspect(name)
            require(state["Running"], f"fixture source {name} was not live before fault")
            containers[name] = cid
        require(len(set(containers.values())) == len(names), "fixture fault roles share a container")
        run("docker", "kill", "--signal", "KILL", *containers.values())
        run("docker", "wait", *containers.values())
        killed = []
        for name, expected in containers.items():
            cid, state, _ = self.inspect(name)
            require(cid == expected and not state["Running"] and not state["OOMKilled"] and state["ExitCode"] == 137,
                    f"{name} did not exit from the requested KILL")
            killed.append({"role": name, "container_id": cid, "exit_code": state["ExitCode"]})
        return killed

    def audit_command(self, *args):
        return ("docker", "exec", self.ids["audit"], *args)

    def probe(self, *args):
        return json.loads(run(*self.audit_command(*PROBE, *args), timeout=42))

    def cleanup(self):
        label = f"label={OWNER}={self.tag}"
        containers = run("docker", "container", "ls", "-aq", "--filter", label).splitlines()
        if containers:
            run("docker", "container", "rm", "-f", *containers)
        networks = run("docker", "network", "ls", "-q", "--filter", label).splitlines()
        if networks:
            run("docker", "network", "rm", *networks)
        require(not run("docker", "container", "ls", "-aq", "--filter", label) and
                not run("docker", "network", "ls", "-q", "--filter", label), "fixture resources remain after cleanup")


def marker(path, process):
    deadline = time.monotonic() + 30
    while True:
        if process.poll() is not None:
            raise ValueError(f"Gateway probe ended before writing {path.name}; see gateway-probe.log")
        try:
            return json.loads(path.read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            if time.monotonic() >= deadline:
                raise ValueError(f"timed out waiting for {path.name}") from None
        time.sleep(0.05)


def write_marker(path, nonce):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(nonce + "\n")
    temporary.replace(path)


def gateway_fault(bridge, roles, mesh, stores, output, *, observe=None, arm_timeout=35,
                  source_name="west", successor_name="spare-west", group=(), gateway_name="gateway"):
    source, standby = roles[source_name], roles[successor_name]
    gateway = roles[gateway_name]
    require(not group or (source_name in group and successor_name not in group),
            "fault group must contain the source and leave the standby available")
    require(gateway.container_config == "/etc/dwe/gateway" and gateway_name not in group,
            "the continuing session requires a surviving Gateway")
    source_url, standby_url = f"https://{source.alias}:8443", f"https://{standby.alias}:8443"
    directory = output / "gateway-fault"
    argv = bridge.audit_command(
        "python3", "-B", "/tools/gateway_recovery_acceptance.py", "--execute-remote", "--mesh", "/audit/mesh.json",
        "--test-world", mesh["world"], "--output", "/evidence/gateway-fault", "--worldctl", "/fixture/bin/worldctl",
        "--store", ",".join(stores), "--store-ca-file", "/audit/store-ca.pem", "--store-cert-file", "/audit/store-client.pem",
        "--store-key-file", "/audit/store-client.key", "--gateway", f"https://{gateway.alias}:8443",
        "--join-token-file", "/audit/join-token", "--source", source.name, "--source-endpoint", source_url,
        "--successor", standby.name, "--successor-endpoint", standby_url, "--arm-timeout", str(arm_timeout), "--recovery-timeout", "30",
        "--request-timeout", "4",
    )
    with (output / "gateway-probe.log").open("w") as log, subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT) as process:
        try:
            armed = marker(directory / "armed.json", process)
            nonce = armed["nonce"]
            require(re.fullmatch("[0-9a-f]{32}", nonce), "invalid Gateway fault nonce")
            expected = {"nonce": nonce, "source": source.name, "successor": standby.name,
                        "source_endpoint": source_url, "successor_endpoint": standby_url}
            require(all(armed[key] == value for key, value in expected.items()), "Gateway armed a different fault")
            if observe is not None:
                observe("armed", armed)
            write_marker(directory / "fault-request", nonce)
            permit = marker(directory / "fault-permit.json", process)
            require(all(permit[key] == value for key, value in expected.items()), "Gateway permit covers a different fault")
            if observe is not None:
                observe("permitted", permit)
            if group:
                killed = bridge.kill_many(group)
                fault = {**next(item for item in killed if item["role"] == source.name), "group": killed}
            else:
                fault = bridge.kill(source.name)
            if observe is not None:
                observe("killed", fault)
            write_marker(directory / "fault-applied", nonce)
            require(process.wait(timeout=50) == 0, "Gateway recovery probe failed; see gateway-probe.log")
        finally:
            if process.poll() is None:
                process.kill()
    verified = verify_run(directory, world=mesh["world"], space=mesh["space"])
    save_json(output / "gateway-verification.json", verified)
    if observe is not None:
        observe("verified", verified)
    return {"fault": fault, "timings": verified["timings"], "receipt_evidence": verified["receipt_evidence"]}


def exercise(bridge, roles, mesh, scratch, output, subnet, result):
    services = {role.name: role for role in roles}
    audit = bridge.start_audit(subnet, scratch, extra_mounts=(mount("bind", output, "/evidence"),))
    result["etcd_version"] = run(*bridge.audit_command("/fixture/bin/etcd", "--version"))
    bridge.start_roles((services[name] for name in STORES), scratch)
    store_urls = {name: f"https://{services[name].alias}:2379" for name in STORES}
    before = bridge.probe("quorum", "--stores", ",".join(store_urls.values()))
    result["quorum_before"] = before
    bridge.start_roles((role for role in roles if role.name not in STORES), scratch)
    expected = {role.name: (role.alias, role.address) for role in roles}
    expected["audit"] = audit
    result["namespaces"] = bridge.namespaces(expected)
    result["mesh"] = bridge.probe("mesh")
    endpoint_ips = {role.alias: role.address for role in roles}
    mesh_ips = {url.removeprefix("https://").partition(":")[0]: ip for url, ip in result["mesh"]["resolved"].items()}
    require(mesh_ips == endpoint_ips, "DNS resolutions differ from the inspected container addresses")

    matches = [name for name, url in store_urls.items() if url == before["leader_endpoint"]]
    require(len(matches) == 1, "reported leader is outside the fixture")
    result["leader_fault"] = bridge.kill(matches[0])
    survivors = [url for name, url in store_urls.items() if name != matches[0]]
    after = bridge.probe("quorum", "--stores", ",".join(survivors))
    require(after["cluster_id"] == before["cluster_id"] and after["leader_id"] != before["leader_id"],
            "a surviving voter did not become the new leader of the original cluster")
    result["quorum_after"] = after
    result["gateway_recovery"] = gateway_fault(bridge, services, mesh, survivors, output)
    final = bridge.probe("quorum", "--stores", ",".join(survivors))
    require(final["cluster_id"] == before["cluster_id"], "the original storage quorum was not retained")
    result["quorum_after_worker_loss"] = final


def digests(binary):
    proof = {}
    for path in sorted(binary.iterdir()):
        with path.open("rb") as executable:
            proof[path.name] = hashlib.file_digest(executable, "sha256").hexdigest()
    return proof


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--etcd-bin-dir", type=Path, required=True, help="directory with the pinned Linux etcd and etcdctl executables")
    parser.add_argument("--output", type=Path, required=True, help="new private evidence directory")
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700)
    tag = "dwe-multihost-tls-" + uuid4().hex
    result = {"status": "failed", "scope": "local_distinct_docker_network_namespaces", "fixture": tag}
    try:
        os.umask(0o077)
        docker_platform = platform()
        result.update(platform=docker_platform, commit=run("git", "rev-parse", "HEAD"),
                      tracked_dirty=bool(run("git", "status", "--porcelain", "--untracked-files=no")),
                      python_image=PYTHON, go_version=run("go", "version"),
                      docker_version=run("docker", "version", "--format", "{{.Server.Version}}"))
        # Credentials and per-voter stores live outside the retained evidence mount.
        with TemporaryDirectory(prefix="dwe-multihost-tls-", dir=output.parent) as temporary:
            scratch = Path(temporary)
            binary = build_bins(scratch, args.etcd_bin_dir.resolve(), docker_platform)
            result["binary_sha256"] = digests(binary)
            bridge = Bridge(tag, docker_platform, binary)
            try:
                subnet = bridge.create_network()
                result["network"] = {"id": bridge.network, "subnet": str(subnet), "internal": True}
                mesh, roles = stage(ROOT, scratch, subnet, tag)
                exercise(bridge, roles, mesh, scratch, output, subnet, result)
            finally:
                bridge.cleanup()
                result["cleaned"] = True
        result["status"] = "passed"
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, subprocess.SubprocessError) as err:
        result["error"] = str(err)
        parser.exit(1, f"multi-host TLS smoke: {err}. Evidence: {output}\n")
    finally:
        save_json(output / "multihost-tls.json", result)
    print(output / "multihost-tls.json")


if __name__ == "__main__":
    main()
