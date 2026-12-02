from copy import deepcopy
import errno
import unittest
from unittest.mock import Mock, patch

import etcd_quorum_audit as audit
from multihost_tls_probe_test import quorum_fixture


STORES = tuple(f"https://etcd-{voter}.example:2379" for voter in "abc")


def fixture(failed=None):
    statuses, health, _ = quorum_fixture(STORES)
    members = [dict(ID=status["Status"]["header"]["member_id"], name=f"etcd-{index}",
                    clientURLs=[endpoint], peerURLs=[endpoint.replace(":2379", ":2380")])
               for index, (status, endpoint) in enumerate(zip(statuses, STORES))]
    live = [index for index, endpoint in enumerate(STORES) if endpoint != failed]
    for index in live:
        statuses[index]["Status"]["leader"] = members[live[-1]]["ID"]
    return {STORES[index]: {"status": [statuses[index]], "health": [health[index]],
                            "membership": {"header": dict(statuses[index]["Status"]["header"]),
                                           "members": deepcopy(members)}} for index in live}


class EtcdQuorumAuditTests(unittest.TestCase):
    def test_all_three_possible_outages_preserve_the_complete_voter_set(self):
        before = audit.verify_samples(fixture(), STORES)
        for failed in STORES:
            samples = fixture(failed)
            for row in samples.values():
                row["membership"]["members"].reverse()
            with self.subTest(failed=failed):
                after = audit.verify_samples(samples, STORES, failed, before)
                self.assertEqual(after["members"], before["members"])
                self.assertEqual(set(after["live_members"]), set(STORES) - {failed})
                self.assertIn(after["leader_id"], after["live_members"].values())

    def test_rejects_a_changed_configuration_even_if_both_survivors_report_it(self):
        failed = STORES[-1]
        before = audit.verify_samples(fixture(), STORES)
        after = fixture(failed)
        for row in after.values():
            row["membership"]["members"][-1]["ID"] -= 100
        with self.assertRaisesRegex(audit.ProbeError, "original voting membership"):
            audit.verify_samples(after, STORES, failed, before)

    def test_rejects_fewer_voters_learners_disagreement_and_wrong_serving_member(self):
        for expected, change in (
            ("exactly three voters", lambda table: table["members"].pop()),
            ("non-voting member", lambda table: table["members"][-1].update(isLearner=True)),
            ("disagree", lambda table: table["members"][-1].update(name="other")),
            ("serving voter", lambda table: table["header"].update(member_id=1)),
        ):
            after = fixture(STORES[-1])
            change(after[STORES[0]]["membership"])
            with self.subTest(expected=expected), self.assertRaisesRegex(audit.ProbeError, expected):
                audit.verify_samples(after, STORES, STORES[-1])

    def test_observes_each_original_address_and_rejects_a_live_listener(self):
        addresses = ("192.0.2.11", "2001:db8::11")
        with patch.object(audit.socket, "create_connection", side_effect=(
            TimeoutError(), ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
        )) as connect:
            observed = audit.observe_unreachable(STORES[0], addresses)
        self.assertEqual(observed["addresses"], dict(zip(addresses, ("timed_out", "ECONNREFUSED"))))
        self.assertEqual([call.args[0] for call in connect.call_args_list], [(ip, 2379) for ip in addresses])

        connection = Mock()
        with patch.object(audit.socket, "create_connection", return_value=connection), self.assertRaisesRegex(
            audit.ProbeError, "still accepts TCP",
        ):
            audit.observe_unreachable(STORES[0], addresses)
        connection.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
