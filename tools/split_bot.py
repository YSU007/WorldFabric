"""Wire and evidence contracts for the optional native Mac capacity Bot."""

from base64 import b64decode, b64encode
from hashlib import sha256


PORTABLE_PATHS = {"-mesh": "<mesh>", "-workload-start-file": "<workload-start>"}
CHUNK_BYTES = 24 << 10
ARTIFACT_BYTES = 1 << 20
MAX_CLOCK_SKEW_NS = 250_000_000
CLOCK_PROBES = 5
CLOCK_PROBE_SECONDS = 5
CLOCK_ERROR = "Mac/Windows Bot clock skew could not be bounded within 250 ms"
ARTIFACTS = ("bot-report.raw.json", "bot-stderr.raw.txt")


def portable_args(command):
    argv = list(command[1:])
    for flag, placeholder in PORTABLE_PATHS.items():
        if argv.count(flag) != 1 or argv.index(flag) + 1 == len(argv):
            raise ValueError("Mac Bot launch is missing its exact mesh or marker path")
        argv[argv.index(flag) + 1] = placeholder
    return argv


def fixed_bot_args(offer, worlds):
    def choice(flag):
        return offer[offer.index(flag) + 1]

    return [
        "-scenario", choice("--scenarios"), "-distribution", choice("--mmo-distribution"),
        "-entities", choice("--entities"), "-observers", choice("--observers"), "-movers", choice("--movers"),
        "-seed", choice("--seed"), "-mesh", PORTABLE_PATHS["-mesh"], "-worlds", worlds,
        "-duration", choice("--duration"), "-round-interval", choice("--round-interval"), "-batch-aoi",
        "-parallelism", choice("--parallelism"), "-aoi-limit", choice("--aoi-limit"),
        "-workload-start-file", PORTABLE_PATHS["-workload-start-file"],
    ]


def local_command(binary, args, config, marker, expected_worlds):
    if not isinstance(args, list) or not all(type(value) is str for value in args):
        raise ValueError("Mac Bot argv does not match the fixed offer")
    argv = list(args)
    worlds = "-worlds"
    if argv.count(worlds) != 1 or argv[argv.index(worlds) + 1:argv.index(worlds) + 2] != [expected_worlds]:
        raise ValueError("Mac Bot must target exactly the fixed loopback Worker endpoints")
    for flag, path in (("-mesh", config), ("-workload-start-file", marker)):
        if argv.count(flag) != 1 or argv[argv.index(flag) + 1:argv.index(flag) + 2] != [PORTABLE_PATHS[flag]]:
            raise ValueError("Mac Bot argv did not provide exactly one portable configuration and marker")
        argv[argv.index(flag) + 1] = str(path)
    return [str(binary), *argv]


def read_marker(marker):
    try:
        with marker.open("rb") as source:
            value = source.read(64)
    except FileNotFoundError:
        return None
    if not value.endswith(b"\n"):
        if len(value) == 64:
            raise ValueError("invalid Mac Bot start marker")
        return None
    if not value[:-1].isdigit() or not 0 < int(value) < 1 << 63:
        raise ValueError("invalid Mac Bot start marker")
    return int(value)


def clock_bounds(sent, remote, received):
    if (not all(clock_stamp(stamp) for stamp in (sent, remote, received)) or sent >= received or
            max(abs(remote - sent), abs(remote - received)) > MAX_CLOCK_SKEW_NS):
        raise ValueError(CLOCK_ERROR)
    return [sent, remote, received]


def clock_stamp(value):
    return type(value) is int and 0 < value < 1 << 63


def clock_choice(samples):
    """Pick one independently valid interval, retaining all original probes."""
    if type(samples) is not list or len(samples) != CLOCK_PROBES:
        raise ValueError("incomplete Bot clock samples")
    best = None
    previous_local, previous_remote = 0, 0
    for i, probe in enumerate(samples):
        if type(probe) is not list or len(probe) != 3 or not all(clock_stamp(stamp) for stamp in probe):
            raise ValueError("invalid Bot clock sample")
        sent, remote, received = probe
        if not previous_local <= sent < received or not previous_remote < remote:
            raise ValueError("Bot clock samples arrived out of order")
        previous_local, previous_remote = received, remote
        if max(abs(remote - sent), abs(remote - received)) <= MAX_CLOCK_SKEW_NS:
            if best is None or received - sent < samples[best][2] - samples[best][0]:
                best = i
    return best


def artifact_info(directory):
    result = {}
    for name in ARTIFACTS:
        path = directory / name
        with path.open("rb") as source:
            raw = source.read(ARTIFACT_BYTES + 1)
        if len(raw) > ARTIFACT_BYTES:
            raise ValueError("Mac Bot artifact exceeds its evidence bound")
        result[name] = {"bytes": len(raw), "sha256": sha256(raw).hexdigest()}
    return result


def send_artifacts(directory, info, send):
    for name in ARTIFACTS:
        path = directory / name
        with path.open("rb") as source:
            for offset in range(0, info[name]["bytes"], CHUNK_BYTES):
                data = source.read(CHUNK_BYTES)
                send(kind="bot-artifact", artifact=name, offset=offset, data=b64encode(data).decode("ascii"))


def receive_artifacts(directory, info, receive):
    if set(info) != set(ARTIFACTS):
        raise ValueError("Mac Bot sent unexpected artifacts")
    for name in ARTIFACTS:
        size = info[name]["bytes"]
        if type(size) is not int or not 0 <= size <= ARTIFACT_BYTES:
            raise ValueError("Mac Bot artifact has an invalid size")
        with (directory / name).open("xb") as target:
            for offset in range(0, size, CHUNK_BYTES):
                frame = receive("bot-artifact")
                raw = b64decode(frame["data"], validate=True)
                if (frame.get("artifact") != name or frame.get("offset") != offset or
                        len(raw) != min(CHUNK_BYTES, size - offset)):
                    raise ValueError("Mac Bot artifact is incomplete or out of order")
                target.write(raw)
    if artifact_info(directory) != info:
        raise ValueError("Mac Bot artifact digest changed in transit")


def validate_receipt(value, argv, marker):
    if (value["argv"] != argv or value["marker_unix_ns"] != marker or
            type(value["pid"]) is not int or value["pid"] <= 0 or
            type(value["exit_code"]) is not int or type(value["timed_out"]) is not bool):
        raise ValueError("invalid Mac Bot launch/delivery receipt")
    return value
