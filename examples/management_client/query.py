"""Read one scoped WorldFabric snapshot with the Python standard library."""

from __future__ import annotations

import argparse
import ipaddress
import json
import ssl
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import (
    HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener,
)

MAX_RESPONSE = 2 << 20


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def read_object(response):
    payload = response.read(MAX_RESPONSE + 1)
    if len(payload) > MAX_RESPONSE:
        raise ValueError("Management response exceeds the client budget")
    value = json.loads(payload)
    if not isinstance(value, dict):
        raise ValueError("Management response must contain an object")
    return value


def query(args):
    origin = urlsplit(args.origin)
    if (origin.scheme not in ("http", "https") or not origin.hostname or origin.username is not None
            or origin.path not in ("", "/") or origin.query or origin.fragment):
        raise ValueError("Provide an HTTP(S) Management origin")
    client_identity = bool(args.cert or args.key)
    authenticated = bool(args.bearer_file or client_identity or args.ca)
    if client_identity and not (args.cert and args.key):
        raise ValueError("Provide both client certificate and key")
    if origin.scheme == "http" and (authenticated or not ipaddress.ip_address(origin.hostname).is_loopback):
        raise ValueError("Use TLS for remote access and for credentials")
    tls = ssl.create_default_context(cafile=args.ca)
    if client_identity:
        tls.load_cert_chain(args.cert, args.key)
    opener = build_opener(ProxyHandler({}), NoRedirect(), HTTPSHandler(context=tls))
    headers = {"Accept": "application/json"}
    if args.bearer_file:
        with open(args.bearer_file, encoding="utf-8") as token_file:
            token = token_file.read(4097).strip()
        if not token or len(token) > 4096 or any(char.isspace() for char in token):
            raise ValueError("Bearer file must contain a single credential")
        headers["Authorization"] = "Bearer " + token

    def read(path, params=None):
        endpoint = origin.geturl().rstrip("/") + "/management/v1" + path
        if params:
            endpoint += "?" + urlencode(params)
        request = Request(endpoint, headers=headers, method="GET")
        with opener.open(request, timeout=3) as result:
            return read_object(result)

    caps = read("/capabilities")
    if caps["apiVersion"] != "v1" or not caps["spaces"]:
        raise ValueError("The endpoint has no compatible WorldFabric Space")
    space = caps["spaces"][0]
    bounds = space["bounds"]
    scope = {"instance": caps["instanceId"], "world": caps["worldId"], "space": space["id"]}
    viewport = {**scope, "limit": 16, "bounds": ",".join(
        str(bounds[corner][axis]) for corner in ("Min", "Max") for axis in ("X", "Y"))}
    snapshot = read("/snapshot", viewport)
    identity = {"instanceId": scope["instance"], "worldId": scope["world"], "spaceId": scope["space"]}
    if any(snapshot.get(key) != value for key, value in identity.items()):
        raise ValueError("Snapshot does not match the authorized Runtime scope")
    out = {"capabilities": caps, "snapshot": snapshot}
    sources = caps.get("eventSources") or []
    if sources:
        events = read("/events", {**scope, "worker": sources[0], "limit": 16})
        if events["sourceId"] != sources[0] or any(
            event["eventOrigin"] != "native.runtime" or event["instanceId"] != scope["instance"]
            or event["worldId"] != scope["world"] or event["spaceId"] != scope["space"]
            or event["sourceGeneration"] != events["next"]["generation"] for event in events["events"]
        ):
            raise ValueError("Event page does not match the authorized Runtime scope")
        out["events"] = events
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("origin", help="origin of the Runtime Management listener")
    parser.add_argument("--ca", help="trusted server CA in PEM format")
    parser.add_argument("--cert", help="client certificate in PEM format")
    parser.add_argument("--key", help="client key in PEM format")
    parser.add_argument("--bearer-file", help="file containing an authorized Bearer credential")
    try:
        print(json.dumps(query(parser.parse_args()), ensure_ascii=False))
    except HTTPError as error:
        try:
            failure = read_object(error)
        except (ValueError, OSError):
            failure = {"code": "http_error"}
        print(json.dumps({"status": error.code, "failure": failure}), file=sys.stderr)
        return 1
    except (KeyError, TypeError, ValueError, OSError) as error:
        print(json.dumps({"code": "management_unavailable", "message": str(error)}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
