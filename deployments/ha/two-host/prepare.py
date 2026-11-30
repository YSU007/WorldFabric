#!/usr/bin/env python3
"""Prepare private Docker Compose bundles for a Mac and a Windows LAN test."""

import argparse
import ipaddress
import json
from pathlib import Path
import re
import secrets
import sys
from tempfile import TemporaryDirectory


ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "tools"))
from multihost_tls_fixture import _issue, _new_issuer, _write
from wal_media_experiment import ETCD


VOTERS = {
    "etcd-a": ("mac", 12379, 12380),
    "etcd-b": ("mac", 12479, 12480),
    "etcd-c": ("windows", 12379, 12380),
}
WORKERS = {
    "west": ("mac", 18443, 19443),
    "east": ("windows", 18443, 19443),
    "spare-east": ("mac", 18444, 19444),
}
GATEWAY_PORT = 18445
PRIVATE_NETWORKS = tuple(ipaddress.IPv4Network(net) for net in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
CONTAINER_UID = "${DWE_UID:?set DWE_UID}:${DWE_GID:?set DWE_GID}"


def lan_address(value):
    try:
        address = ipaddress.IPv4Address(value)
    except ipaddress.AddressValueError as err:
        raise argparse.ArgumentTypeError("expected an IPv4 address") from err
    if not any(address in network for network in PRIVATE_NETWORKS):
        raise argparse.ArgumentTypeError("expected a private LAN IPv4 address")
    return str(address)


def save_json(path, data):
    _write(path, (json.dumps(data, indent=2) + "\n").encode())


def https(ip, port):
    return f"https://{ip}:{port}"


def publish(ip, port):
    return {"host_ip": ip, "published": str(port), "target": port, "protocol": "tcp"}


def mount(source, target, read_only=True):
    return {
        "type": "bind", "source": source, "target": target,
        "read_only": read_only, "bind": {"create_host_path": False},
    }


def service(image, ip, ports, mounts):
    return {
        "image": image,
        "user": CONTAINER_UID,
        "read_only": True,
        "cap_drop": ["ALL"],
        "security_opt": ["no-new-privileges:true"],
        "ports": [publish(ip, port) for port in ports],
        "volumes": mounts,
    }


def make_voter(host, name, ip, client_port, peer_port, cluster, run, store, raft, *, peer_host):
    role = host / name
    tls = role / "tls"
    tls.mkdir(mode=0o700, parents=True)
    (role / "data").mkdir(mode=0o700)
    local_names = (f"DNS:{peer_host}",) if peer_host != ip else ()
    _issue(tls / "client-listener.crt", tls / "client-listener.key", store,
           name, "serverAuth", (f"IP:{ip}", "IP:127.0.0.1", "IP:0.0.0.0") + local_names)
    _issue(tls / "gateway-client.crt", tls / "gateway-client.key", store, name, "clientAuth")
    _issue(tls / "peer.crt", tls / "peer.key", raft, name, "serverAuth", (f"IP:{ip}",) + local_names)
    _issue(tls / "peer-client.crt", tls / "peer-client.key", raft, name, "clientAuth")
    _write(tls / "client-ca.crt", store.certificate.read_bytes())
    _write(tls / "peer-ca.crt", raft.certificate.read_bytes())

    definitions = service(ETCD, ip, [client_port, peer_port], [
        mount(f"./{name}/tls", "/etc/dwe/etcd/tls"),
        mount(f"./{name}/data", "/var/lib/dwe-etcd", False),
    ])
    definitions["entrypoint"] = ["/usr/local/bin/etcd"]
    definitions["environment"] = {
        "ETCD_NAME": name, "ETCD_DATA_DIR": "/var/lib/dwe-etcd",
        "ETCD_LISTEN_CLIENT_URLS": https("0.0.0.0", client_port),
        "ETCD_ADVERTISE_CLIENT_URLS": https(ip, client_port),
        "ETCD_LISTEN_PEER_URLS": https("0.0.0.0", peer_port),
        "ETCD_INITIAL_ADVERTISE_PEER_URLS": https(peer_host, peer_port),
        "ETCD_INITIAL_CLUSTER": cluster, "ETCD_INITIAL_CLUSTER_TOKEN": run,
        "ETCD_INITIAL_CLUSTER_STATE": "new", "ETCD_ENABLE_GRPC_GATEWAY": "true",
        "ETCD_CLIENT_CERT_AUTH": "true", "ETCD_PEER_CLIENT_CERT_AUTH": "true",
        "ETCD_TRUSTED_CA_FILE": "/etc/dwe/etcd/tls/client-ca.crt",
        "ETCD_CERT_FILE": "/etc/dwe/etcd/tls/client-listener.crt",
        "ETCD_KEY_FILE": "/etc/dwe/etcd/tls/client-listener.key",
        "ETCD_CLIENT_CERT_FILE": "/etc/dwe/etcd/tls/gateway-client.crt",
        "ETCD_CLIENT_KEY_FILE": "/etc/dwe/etcd/tls/gateway-client.key",
        "ETCD_PEER_TRUSTED_CA_FILE": "/etc/dwe/etcd/tls/peer-ca.crt",
        "ETCD_PEER_CERT_FILE": "/etc/dwe/etcd/tls/peer.crt",
        "ETCD_PEER_KEY_FILE": "/etc/dwe/etcd/tls/peer.key",
        "ETCD_PEER_CLIENT_CERT_FILE": "/etc/dwe/etcd/tls/peer-client.crt",
        "ETCD_PEER_CLIENT_KEY_FILE": "/etc/dwe/etcd/tls/peer-client.key",
        "ETCD_PEER_CERT_ALLOWED_CN": ",".join(VOTERS),
    }
    return definitions


def make_engine(host, name, ip, api_port, ops_port, image, mesh, mesh_ca, server_ca,
                *, store=None, store_endpoints="", worlds="", join=None, compose_name=False):
    role = host / name
    tls = role / "tls"
    tls.mkdir(mode=0o700, parents=True)
    _write(role / "mesh.json", mesh)
    names = (f"IP:{ip}", f"DNS:{name}") if compose_name else (f"IP:{ip}",)
    _issue(tls / "server.crt", tls / "server.key", server_ca, name, "serverAuth", names)
    _write(tls / "mesh-ca.crt", mesh_ca.certificate.read_bytes())
    ports = [api_port]
    if ops_port is not None:
        ports.append(ops_port)
    definition = service(image, ip, ports, [mount(f"./{name}", "/etc/dwe/runtime")])
    definition["pull_policy"] = "never"
    binary = "gatewayd" if join is not None else "worldd"
    command = [
        f"/usr/local/bin/{binary}", "-mesh", "/etc/dwe/runtime/mesh.json", "-listen", f"0.0.0.0:{api_port}",
        "-tls-cert-file", "/etc/dwe/runtime/tls/server.crt", "-tls-key-file", "/etc/dwe/runtime/tls/server.key",
        "-peer-ca-file", "/etc/dwe/runtime/tls/mesh-ca.crt",
    ]
    if join is not None:
        _write(role / "join-token", join)
        command += ["-worlds", worlds, "-join-token-file", "/etc/dwe/runtime/join-token", "-retain-remote-regions"]
    else:
        _issue(tls / "store-client.crt", tls / "store-client.key", store, name, "clientAuth")
        _write(tls / "store-ca.crt", store.certificate.read_bytes())
        command += [
            "-node", name, "-advertise", https(ip, api_port), "-ops-listen", f"0.0.0.0:{ops_port}",
            "-store", store_endpoints, "-store-ca-file", "/etc/dwe/runtime/tls/store-ca.crt",
            "-store-cert-file", "/etc/dwe/runtime/tls/store-client.crt",
            "-store-key-file", "/etc/dwe/runtime/tls/store-client.key",
        ]
    definition["command"] = command
    return definition


def render_bundle(output, addresses, image, placement, *, mac_docker_network, windows_bind_ip, tune_coupled):
    run = f"dwe-two-host-{secrets.token_hex(6)}"
    mesh = json.loads((ROOT / "deployments/ha/multi-host/examples/mesh.base.json").read_text())
    mesh.update(world=run, secret=secrets.token_urlsafe(32), client_token=secrets.token_urlsafe(32),
                standby=[{"cell": "east", "node": "spare-east"}])
    if placement == "compact":
        mesh.update(durable_sticky_ownership=True, scoped_work_index=True, revisioned_work_index=True,
                    sticky_motion_pages=True, sticky_motion_marker_delta=True)
    if tune_coupled:
        mesh.update(scoped_work_index=True, revisioned_work_index=True, fused_work_tick_read=True,
                    revision_hinted_work_tick_read=True, durable_handoff_batch=True, durable_target_commit=True,
                    durable_motion_ack_velocity=True)
    if mac_docker_network:
        mesh["member_lease_ttl"] = 9_000_000_000
    mesh_bytes = (json.dumps(mesh, indent=2) + "\n").encode()
    join = (secrets.token_urlsafe(32) + "\n").encode()
    output.mkdir(mode=0o700)
    audit = output / "audit"
    audit.mkdir(mode=0o700)
    _write(audit / "mesh.json", mesh_bytes)
    _write(audit / "join-token", join)
    compose = {host: {"name": run, "services": {}} for host in addresses}
    stores = [https(addresses[host], client) for host, client, _ in VOTERS.values()]
    workers = {name: {"endpoint": https(addresses[host], api), "ops": https(addresses[host], ops)}
               for name, (host, api, ops) in WORKERS.items()}
    peer_hosts = {name: name if mac_docker_network and host == "mac" else addresses[host]
                  for name, (host, _, _) in VOTERS.items()}
    cluster = ",".join(f"{name}={https(peer_hosts[name], peer)}" for name, (_, _, peer) in VOTERS.items())
    # On this 2+1 layout, any usable quorum has at least one Mac voter.
    mac_stores = [https(name, client) for name, (host, client, _) in VOTERS.items() if host == "mac"]

    with TemporaryDirectory(prefix=".issuer-", dir=output) as issuers:
        certs = Path(issuers)
        store, raft, mesh_ca, gateway = (_new_issuer(certs, name) for name in ("Authority", "Raft", "Mesh", "Gateway"))
        for name, (host, client, peer) in VOTERS.items():
            compose[host]["services"][name] = make_voter(
                output / host, name, addresses[host], client, peer, cluster, run, store, raft, peer_host=peer_hosts[name])
        for name, (host, api, ops) in WORKERS.items():
            compose[host]["services"][name] = make_engine(
                output / host, name, addresses[host], api, ops, image, mesh_bytes, mesh_ca, mesh_ca,
                store=store, store_endpoints=",".join(mac_stores if mac_docker_network and host == "mac" else stores),
                compose_name=mac_docker_network is not None and name == "west")
        # The local ingress can skip the Mac published port's hairpin path.
        west_ingress = https("west", WORKERS["west"][1]) if mac_docker_network else workers["west"]["endpoint"]
        compose["mac"]["services"]["gateway"] = make_engine(
            output / "mac", "gateway", addresses["mac"], GATEWAY_PORT, None, image, mesh_bytes, mesh_ca, gateway,
            worlds=",".join((west_ingress, workers["east"]["endpoint"])), join=join,
            compose_name=mac_docker_network is not None)
        _write(audit / "http-ca.pem", mesh_ca.certificate.read_bytes() + gateway.certificate.read_bytes())
        _write(audit / "store-ca.pem", store.certificate.read_bytes())
        _issue(audit / "store-client.pem", audit / "store-client.key", store, "DWE two-host audit", "clientAuth")

    if mac_docker_network:
        mac = compose["mac"]
        mac["networks"] = {"default": {}, "windows-relay": {"external": True, "name": mac_docker_network}}
        for definition in mac["services"].values():
            definition["networks"] = ["default", "windows-relay"]
        for definition in compose["windows"]["services"].values():
            definition["extra_hosts"] = {name: addresses["mac"] for name, (host, _, _) in VOTERS.items() if host == "mac"}
            ports = definition["ports"]
            definition["ports"] = ports + [port | {"host_ip": windows_bind_ip} for port in ports]

    for host, definitions in compose.items():
        save_json(output / host / "compose.json", definitions)
    save_json(audit / "endpoints.json", {
        "world": run, "stores": stores, "workers": workers, "gateway": https(addresses["mac"], GATEWAY_PORT),
    })



def prepare(output, addresses, image, placement, *, mac_docker_network=None, windows_bind_ip=None,
            tune_coupled=False):
    if tune_coupled and placement != "coupled":
        raise ValueError("--tune-coupled requires --placement coupled")
    if (mac_docker_network is None) != (windows_bind_ip is None):
        raise ValueError("the relay requires --mac-docker-network and --windows-bind-ip together")
    if mac_docker_network is not None:
        if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", mac_docker_network):
            raise ValueError("use a literal Docker network name")
        if mac_docker_network in {"bridge", "host", "none"}:
            raise ValueError("use a dedicated Docker network for the relay")
        if windows_bind_ip in addresses.values():
            raise ValueError("Windows guest bind IP needs to differ from both advertised IPv4 addresses")
    if output.exists() or output.is_symlink():
        raise FileExistsError(f"bundle already exists at {output}")
    with TemporaryDirectory(prefix=".prepare-", dir=output.parent) as staging:
        bundle = Path(staging) / "bundle"
        render_bundle(bundle, addresses, image, placement, mac_docker_network=mac_docker_network,
                      windows_bind_ip=windows_bind_ip, tune_coupled=tune_coupled)
        if output.exists() or output.is_symlink():
            raise FileExistsError(f"bundle already exists at {output}")
        bundle.rename(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mac-ip", required=True, type=lan_address)
    parser.add_argument("--windows-ip", required=True, type=lan_address, help="advertised Windows TLS IPv4 address")
    parser.add_argument("--mac-docker-network", help="external Docker network containing the optional Windows relay")
    parser.add_argument("--windows-bind-ip", type=lan_address, help="additional Windows guest IPv4 for SSH forwarding")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--image", required=True, help="prebuilt local engine image tag shared by both hosts")
    parser.add_argument("--placement", choices=("coupled", "compact"), default="coupled")
    parser.add_argument("--tune-coupled", action="store_true", help="enable optimized geometry-following MMO paths")
    args = parser.parse_args()
    if args.mac_ip == args.windows_ip:
        parser.error("the two hosts need distinct IPv4 addresses")
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9/._:@-]{0,199}", args.image):
        parser.error("use a literal Docker image reference")
    try:
        prepare(args.output, {"mac": args.mac_ip, "windows": args.windows_ip}, args.image, args.placement,
                mac_docker_network=args.mac_docker_network, windows_bind_ip=args.windows_bind_ip, tune_coupled=args.tune_coupled)
    except ValueError as err:
        parser.error(str(err))
    except (OSError, RuntimeError) as err:
        parser.exit(1, f"{err}\n")
    print(args.output)


if __name__ == "__main__":
    main()
