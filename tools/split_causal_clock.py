"""Prove an interior window on the Windows monotonic clock using ordered wire events."""
MAX_WALL_ANCHOR_DISAGREEMENT_NS = 50_000_000
MAX_WALL_PAIR_SPAN_NS = 5_000_000
MAX_START_MARKER_DELAY_NS = 250_000_000


def _require(statement, message):
    if not statement:
        raise ValueError(message)


def _stamp(value):
    return type(value) is int and 0 < value < 1 << 63


def _pair(value):
    _require(type(value) is list and len(value) == 3 and all(_stamp(item) for item in value),
             "each clock observation requires a monotonic/wall/monotonic timestamp triple")
    left, wall, right = value
    _require(0 <= right - left <= MAX_WALL_PAIR_SPAN_NS, "a same-host clock pairing is too wide")
    return left, wall, right


def _notice(value, *, start):
    names = {"win_wall_ns", "win_mono_ns", "mac_pair"}
    if start:
        names.add("mac_marker_ns")
    _require(type(value) is dict and value.keys() == names, "unexpected workload notice fields")
    _require(all(_stamp(value[key]) for key in names - {"mac_pair"}), "invalid workload notice timestamp")
    return value["win_wall_ns"], value["win_mono_ns"], _pair(value["mac_pair"])


def _probes(value):
    _require(type(value) is list and 0 < len(value) <= 8, "invalid causal probe batch size")
    checked = []
    for seq, item in enumerate(value):
        _require(type(item) is dict and item.keys() == {"seq", "win_sent_mono_ns", "win_recv_mono_ns", "mac"},
                 "unexpected causal probe fields")
        sent, received = item["win_sent_mono_ns"], item["win_recv_mono_ns"]
        _require(type(item["seq"]) is int and item["seq"] == seq and _stamp(sent) and _stamp(received)
                 and sent <= received, "invalid causal probe sequence or Windows monotonic interval")
        mac = _pair(item["mac"])
        if checked:
            _, previous_receive, previous_mac = checked[-1]
            _require(previous_receive <= sent and previous_mac[2] <= mac[0], "causal probes overlap or reorder")
        checked.append((sent, received, mac))
    return checked


def verify_window(proof, mac_start_ns, mac_end_ns):
    """Return independently selected Windows windows. The Bot report is read unchanged."""
    _require(_stamp(mac_start_ns) and _stamp(mac_end_ns) and mac_start_ns < mac_end_ns, "invalid Bot workload times")
    _require(type(proof) is dict and proof.keys() == {"start_notice", "before", "cut", "result_notice"},
             "missing or unknown causal window evidence")
    duration_ns = mac_end_ns - mac_start_ns
    begin_wall, begin_mono, begin_mac = _notice(proof["start_notice"], start=True)
    end_wall, end_mono, end_mac = _notice(proof["result_notice"], start=False)
    before, cut = _probes(proof["before"]), _probes(proof["cut"])
    _require(proof["start_notice"]["mac_marker_ns"] == mac_start_ns, "native marker differs from Bot report")
    begin_left, begin_mac_wall, begin_right = begin_mac
    _require(0 <= begin_mac_wall - mac_start_ns <= MAX_START_MARKER_DELAY_NS, "Mac did not witness the original marker in time")
    _require(before[-1][1] <= begin_mono <= cut[0][0] and cut[-1][1] <= end_mono and begin_wall < end_wall,
             "Windows boundary events are misordered")
    _require(before[-1][2][2] <= begin_left <= begin_right <= cut[0][2][0] and cut[-1][2][2] <= end_mac[0],
             "Mac boundary events are misordered")

    # Anchor the Bot's original wall marker to the Mac monotonic clock at discovery.
    # Same-host clock pairs expose a discontinuity. Keep a conservative guard margin
    # both sides of the inferred start, so a cutoff can only reduce accepted coverage.
    active_pairs = [begin_mac, *(observed for _, _, observed in cut), end_mac]
    minimum_offset = min(left - wall for left, wall, _ in active_pairs)
    maximum_offset = max(right - wall for _, wall, right in active_pairs)
    _require(maximum_offset - minimum_offset <= MAX_WALL_ANCHOR_DISAGREEMENT_NS,
             "Mac wall and monotonic clocks diverged during the workload")
    _require(abs((end_wall - begin_wall) - (end_mono - begin_mono)) <= MAX_WALL_ANCHOR_DISAGREEMENT_NS,
             "Windows wall and monotonic clocks diverged during the workload")
    earliest_mac_start = mac_start_ns + minimum_offset - MAX_WALL_ANCHOR_DISAGREEMENT_NS
    earliest_mac_end = earliest_mac_start + duration_ns
    _require(end_mac[0] >= earliest_mac_end and end_mac[1] >= mac_end_ns, "result notice predates Bot completion")

    # A Windows request was sent before its observed Mac response. Use that
    # direction only. The result notice is the receipt of the original Bot result.
    start_candidates = [sent for sent, _, mac in before if mac[2] < earliest_mac_start and mac[1] < mac_start_ns]
    cut_candidates = [sent for sent, _, mac in cut if mac[2] < earliest_mac_end and mac[1] < mac_end_ns]
    _require(bool(start_candidates) and bool(cut_candidates), "no causally valid Windows boundary")
    guaranteed = [begin_mono, max(cut_candidates)]
    possible = [max(start_candidates), end_mono]
    _require(possible[0] <= guaranteed[0] < guaranteed[1] <= possible[1], "invalid nested Windows evidence interval")
    _require((guaranteed[1] - guaranteed[0]) * 5 >= duration_ns * 4,
             "the guaranteed Windows interval covers less than 80% of the original workload")
    return {"guaranteed_monotonic_ns": guaranteed, "possible_monotonic_ns": possible,
            "marker_unix_ns": begin_wall,
            "duration_ns": duration_ns, "mac_anchor_spread_ns": maximum_offset - minimum_offset}
