"""Ephemeral Production mTLS for a loopback capacity experiment."""

import hashlib
import json
import secrets
import ssl
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from multihost_tls_fixture import _issue, _new_issuer, _write

CONNECTION = "capacity"


def temporary_studio_tls(directory, workers, world):
    directory.mkdir(mode=0o700)
    issuer = _new_issuer(directory, "capacity-ca")
    certs = {name: (directory / (name + ".pem"), directory / (name + ".key"))
             for name in ("server", "studio", "observer")}
    _issue(*certs["server"], issuer, "Capacity Server", "serverAuth", ("IP:127.0.0.1",))
    _issue(*certs["studio"], issuer, "Capacity Studio", "clientAuth")
    _issue(*certs["observer"], issuer, "Capacity Observer", "clientAuth")
    return StudioTLS(directory, issuer.certificate, certs, workers, world)


class StudioTLS:
    def __init__(self, directory, ca, certs, workers, world):
        self.directory = directory
        self.ca = ca
        self.server, self.studio, self.observer = (certs[name] for name in ("server", "studio", "observer"))
        self.studio_auth = self._context(self.studio)
        self.observer_auth = self._context(self.observer)
        self.tokens = []
        self.policies = []
        for index in range(workers):
            token = secrets.token_hex(32)
            token_path = directory / f"worker-{index}.token"
            policy_path = directory / f"worker-{index}.json"
            _write(token_path, token.encode())
            policy = {"principals": [{"id": "bench-studio", "role": "Developer", "worlds": [world],
                                      "tokenSha256": hashlib.sha256(token.encode()).hexdigest()}]}
            _write(policy_path, json.dumps(policy).encode())
            self.tokens.append(token_path)
            self.policies.append(policy_path)

    def _context(self, identity=None):
        client = ssl.create_default_context(cafile=str(self.ca))
        client.minimum_version = ssl.TLSVersion.TLSv1_3
        if identity is not None:
            client.load_cert_chain(*identity)
        return client

    def worker_flags(self, index):
        return ["-management-mode", "production", "-management-access-file", str(self.policies[index]),
                "-management-cert-file", str(self.server[0]), "-management-key-file", str(self.server[1]),
                "-management-client-ca-file", str(self.ca)]

    def worker_reader(self, index):
        token = self.tokens[index].read_text()

        def read(address, *, timeout):
            return urlopen(Request(address, headers={"Authorization": "Bearer " + token}),
                           timeout=timeout, context=self.studio_auth)

        return read

    def studio_reader(self, address, *, timeout):
        return urlopen(address, timeout=timeout, context=self.observer_auth)

    def studio_flags(self, ports, etcd_endpoint):
        with urlopen(Request(etcd_endpoint + "/v3/maintenance/status", b"{}",
                             {"Content-Type": "application/json"}), timeout=3) as reply:
            cluster = json.loads(reply.read(1 << 16))["header"]["cluster_id"]
        if not isinstance(cluster, str) or not cluster.isdecimal() or not (0 < int(cluster) < 1 << 64):
            raise ValueError("missing isolated etcd cluster identity")
        config_path = self.directory / "studio.json"
        settings = [{"origin": "https://" + address, "tokenFile": str(token), "caFile": str(self.ca),
                     "certFile": str(self.studio[0]), "keyFile": str(self.studio[1])}
                    for address, token in zip(ports, self.tokens, strict=True)]
        fingerprint = hashlib.sha256(ssl.PEM_cert_to_DER_cert(self.observer[0].read_text())).hexdigest()
        config = {"certFile": str(self.server[0]), "keyFile": str(self.server[1]), "clientCaFile": str(self.ca),
                  "connections": [{"id": CONNECTION, "label": "Capacity Study", "storageClusterId": cluster,
                                   "workers": settings}],
                  "principals": [{"id": "capacity-observer", "role": "Viewer", "certificateSha256": fingerprint,
                                  "connections": [CONNECTION]}]}
        _write(config_path, json.dumps(config).encode())
        return ["-production-config", str(config_path)]

    def probe_flags(self):
        return ["-connection", CONNECTION, "-ca-file", str(self.ca),
                "-client-cert-file", str(self.observer[0]), "-client-key-file", str(self.observer[1])]

    def verify_viewer(self, origin):
        endpoint = origin + "/studio/v1/capabilities?" + urlencode({"connection": CONNECTION})
        try:
            with urlopen(endpoint, timeout=3, context=self._context()):
                raise ValueError("Production Studio accepted observation without a client certificate")
        except HTTPError as err:
            if err.code != 403:
                raise
        except URLError as err:
            if not isinstance(err.reason, ssl.SSLError):
                raise
        except ssl.SSLError:
            pass
