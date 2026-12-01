"""Session-scoped HTTP/1.1 metrics reads for the private capacity endpoints."""

from http.client import HTTPConnection, IncompleteRead
import re


CONNECTION_FIELD = "http_connection"
COUNTS_FIELD = "sampler_connections"


def count_connection(counts, row):
    state = row.get(CONNECTION_FIELD)
    if state not in counts:
        raise ValueError("missing or invalid sampler connection outcome")
    counts[state] += 1


def connection_counts(rows=()):
    counts = {"fresh": 0, "reused": 0}
    for row in rows:
        count_connection(counts, row)
    return counts


class LoopbackMetrics:
    """Owned by one sampler, with one connection per exact loopback endpoint.

    The last connection outcome counts attempts, including failed observations.
    """

    def __init__(self, timeout):
        self.timeout = timeout
        self.connections = {}
        self.last_connection = None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        for connection in self.connections.values():
            connection.close()
        self.connections.clear()

    def read(self, endpoint, limit, *, response_label, size_error):
        match = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})", endpoint or "")
        self.last_connection = "fresh"
        if match is None or int(match[1]) > 65535:
            raise ValueError("persistent metrics require an exact private IPv4 loopback endpoint")
        connection = self.connections.get(endpoint)
        if connection is None:
            connection = HTTPConnection("127.0.0.1", int(match[1]), timeout=self.timeout)
        else:
            self.last_connection = "reused"
        # Keep a socket only after receiving one complete, bounded response.
        # A transport error leaves this scheduled sample failed, even on reuse.
        keep = False
        try:
            connection.request("GET", "/metrics")
            with connection.getresponse() as response:
                if response.status != 200:
                    raise ValueError(f"{response_label} returned HTTP {response.status}")
                body = response.read(limit + 1)
                if len(body) > limit:
                    raise ValueError(size_error)
                if response.length not in (None, 0):
                    raise IncompleteRead(body, response.length)
                keep = not response.will_close and connection.sock is not None
                return body
        finally:
            if keep:
                self.connections[endpoint] = connection
            else:
                self.connections.pop(endpoint, None)
                connection.close()
