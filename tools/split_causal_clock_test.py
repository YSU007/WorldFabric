import unittest

from split_causal_clock import verify_window

MS = 1_000_000
SECOND = 1000 * MS
WALL = 1_796_168_000 * SECOND
MAC = 6_000 * SECOND
WINDOWS = 90_000 * SECOND


def causal_case(seconds, *, windows_wall_offset=351 * MS):
    duration = seconds * SECOND

    def pair(after_start):
        return [MAC + after_start, WALL + after_start, MAC + after_start + 1000]

    def probe(seq, mac_position, win_sent):
        return {"seq": seq, "win_sent_mono_ns": WINDOWS + win_sent,
                "win_recv_mono_ns": WINDOWS + win_sent + 2 * MS, "mac": pair(mac_position)}

    proof = {
        "before": [probe(0, -900 * SECOND, -900 * SECOND), probe(1, -899 * SECOND, -899 * SECOND)],
        "start_notice": {"win_wall_ns": WALL - windows_wall_offset + 40 * MS, "win_mono_ns": WINDOWS + 40 * MS,
                         "mac_marker_ns": WALL, "mac_pair": pair(39 * MS)},
        "cut": [probe(0, duration - 1500 * MS, duration - 1501 * MS),
                probe(1, duration - 500 * MS, duration - 501 * MS),
                probe(2, duration + 1 * MS, duration - 1 * MS)],
        "result_notice": {"win_wall_ns": WALL - windows_wall_offset + duration + 110 * MS,
                          "win_mono_ns": WINDOWS + duration + 110 * MS, "mac_pair": pair(duration + 105 * MS)},
    }
    return proof, WALL, WALL + duration


class CausalClockTest(unittest.TestCase):
    def test_exact_causality_independent_of_wall_offsets(self):
        for seconds in (15, 600):
            for offset in (-500 * SECOND, 351 * MS, 900 * SECOND):
                proof, start, end = causal_case(seconds, windows_wall_offset=offset)
                evidence = verify_window(proof, start, end)
                self.assertEqual(evidence["guaranteed_monotonic_ns"],
                                 [WINDOWS + 40 * MS, WINDOWS + seconds * SECOND - 501 * MS])
                self.assertEqual(evidence["possible_monotonic_ns"],
                                 [WINDOWS - 899 * SECOND, WINDOWS + seconds * SECOND + 110 * MS])
                self.assertEqual(evidence["duration_ns"], seconds * SECOND)
                self.assertEqual(evidence["marker_unix_ns"], proof["start_notice"]["win_wall_ns"])

    def test_missing_both_feasible_cutoffs_is_an_error(self):
        proof, start, end = causal_case(600)
        proof["cut"] = [{**proof["cut"][2], "seq": 0}]
        with self.assertRaisesRegex(ValueError, "no causally valid"):
            verify_window(proof, start, end)

    def test_rejects_raw_marker_replacement(self):
        proof, start, end = causal_case(600)
        proof["start_notice"]["mac_marker_ns"] += 1
        with self.assertRaisesRegex(ValueError, "marker differs"):
            verify_window(proof, start, end)

    def test_rejects_mac_wall_jump(self):
        proof, start, end = causal_case(600)
        proof["result_notice"]["mac_pair"][1] += 65 * MS
        with self.assertRaisesRegex(ValueError, "Mac wall"):
            verify_window(proof, start, end)

    def test_rejects_windows_wall_jump(self):
        proof, start, end = causal_case(600)
        proof["result_notice"]["win_wall_ns"] -= 65 * MS
        with self.assertRaisesRegex(ValueError, "Windows wall"):
            verify_window(proof, start, end)

    def test_rejects_nonwindow_coverage(self):
        proof, start, end = causal_case(600)
        anytime = MAC + 10 * SECOND
        proof["cut"] = [{"seq": 0, "win_sent_mono_ns": WINDOWS + 10 * SECOND,
                        "win_recv_mono_ns": WINDOWS + 10 * SECOND + 1000,
                        "mac": [anytime, WALL + 10 * SECOND, anytime + 1000]}]
        with self.assertRaisesRegex(ValueError, "less than 80%"):
            verify_window(proof, start, end)

    def test_rejects_postdated_start_notice_and_unsorted_probes(self):
        proof, start, end = causal_case(600)
        proof["start_notice"]["mac_pair"][1] = start - 1
        with self.assertRaisesRegex(ValueError, "witness the original"):
            verify_window(proof, start, end)
        proof, start, end = causal_case(600)
        proof["before"][1]["seq"] = 0
        with self.assertRaisesRegex(ValueError, "sequence"):
            verify_window(proof, start, end)


if __name__ == "__main__":
    unittest.main()
