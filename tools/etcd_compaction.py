"""Exact optional compaction settings for the native capacity fixture."""

_GO_INT_MAX = (1 << 63) - 1
_MAX_SLEEP_MS = _GO_INT_MAX // 1_000_000
_OPTIONS = (
    ("batch_limit", "--etcd-compaction-batch-limit", "--compaction-batch-limit", _GO_INT_MAX,
     "maximum MVCC entries visited per etcd compaction batch"),
    ("sleep_ms", "--etcd-compaction-sleep-ms", "--compaction-sleep-interval", _MAX_SLEEP_MS,
     "delay in milliseconds between etcd compaction batches"),
)


def add_arguments(parser):
    for _, flag, _, _, help_text in _OPTIONS:
        parser.add_argument(flag, type=int, help=help_text)


def tuning(batch_limit=None, sleep_ms=None):
    values = {}
    for (key, flag, _, maximum, _), value in zip(_OPTIONS, (batch_limit, sleep_ms), strict=True):
        if value is None:
            continue
        # etcd v3.7.1 replaces zero with the MVCC default.
        if type(value) is not int or not 1 <= value <= maximum:
            raise ValueError(f"{flag} must be a positive integer up to {maximum}")
        values[key] = value
    return values


def capacity_args(values):
    return [part for key, flag, _, _, _ in _OPTIONS if key in values for part in (flag, str(values[key]))]


def has_capacity_args(command):
    names = {flag for _, flag, _, _, _ in _OPTIONS}
    return any(option.split("=", 1)[0] in names for option in command)


def native_args(values):
    arguments = []
    for key, _, native, _, _ in _OPTIONS:
        if key in values:
            value = f"{values[key]}ms" if key == "sleep_ms" else str(values[key])
            arguments.extend((native, value))
    return arguments


def check_native_launch(command, values):
    arguments = native_args(values)
    configured = dict(zip(arguments[::2], arguments[1::2], strict=True))
    for _, _, native, _, _ in _OPTIONS:
        prefix = native.removeprefix("--")
        names = (native, "--experimental-" + prefix, "-" + prefix, "-experimental-" + prefix)
        found = [i for i, item in enumerate(command) if item.split("=", 1)[0] in names]
        if native in configured:
            if len(found) == 1 and command[found[0]:found[0] + 2] == [native, configured[native]]:
                continue
        elif not found:
            continue
        raise ValueError(f"native etcd launch disagrees with {native} in the compaction manifest")


def check_manifest(layout, expected):
    found = layout.get("compaction_tuning", {})
    if ((not expected and "compaction_tuning" in layout) or
            not isinstance(found, dict) or found.keys() != expected.keys() or
            any(type(value) is not int or value != expected[key] for key, value in found.items())):
        raise ValueError("etcd compaction settings in the manifest differ from the verified offer")
