import unittest
from contextlib import redirect_stdout
from io import StringIO

from ..checkers import LimitChecker, MembershipChecker, QuotaChecker, RoutingChecker


class LimitTests(unittest.TestCase):
    def setUp(self):
        self.checker = LimitChecker(2, 1)

    def admit(self, ts, user="1", node="n1", request="r"):
        self.checker.process_event(dict(event="admission", source=node, ts_ns=ts,
                                        user_id=user, request_id=request))

    def test_limit_and_excess(self):
        self.admit(10)
        self.admit(20)
        self.assertEqual(self.checker.get_max("1"), 2)
        with self.assertRaisesRegex(AssertionError, "user=1.*3.*L=2"):
            self.admit(30)

    def test_independent_users(self):
        self.admit(1)
        self.admit(2)
        self.admit(2, "2")
        self.assertEqual(self.checker.get_max("2"), 1)
        self.assertEqual(self.checker.get_count("3", 5), 0)

    def test_inclusive_left_boundary(self):
        self.admit(10)
        self.admit(1_000_000_010)
        self.assertEqual(self.checker.get_count(1, 1_000_000_010), 2)
        self.assertEqual(self.checker.get_count(1, 1_000_000_011), 1)

    def test_late_admission(self):
        self.admit(2_000_000_001)
        self.admit(10)
        self.admit(9)
        self.assertEqual(self.checker.get_count(1, 9), 1)
        self.assertEqual(self.checker.get_max(1), 2)

    def test_late_excess_only_at_later_endpoint(self):
        self.admit(500)
        self.admit(1_000_000_001)
        with self.assertRaisesRegex(AssertionError, "1000000001"):
            self.admit(1)

    def test_same_timestamp(self):
        self.admit(10)
        self.admit(10)
        self.assertEqual(self.checker.get_count(1, 10), 2)
        with self.assertRaises(AssertionError):
            self.admit(10)

    def test_repeated_request_counts_on_both_nodes(self):
        self.admit(1)
        self.admit(2, node="n2")
        self.assertEqual(self.checker.peak_by_node(1, {"r"}), {"n1": 1, "n2": 1})

    def test_history_survives_restart_and_quota(self):
        self.admit(5)
        for event in ("init", "quota_changed"):
            self.checker.process_event(dict(event=event, source="n1"))
        self.admit(6)
        self.assertEqual(self.checker.get_count(1, 6), 2)

    def test_stage_does_not_inherit_maximum(self):
        self.admit(1)
        self.admit(2)
        self.admit(2_000_000_000, request="new")
        self.admit(4_000_000_000, request="later")
        self.assertEqual(self.checker.peak_by_node(1, {"new", "later"}), {"n1": 1})
        self.assertEqual(self.checker.get_max(1), 2)


class StateTests(unittest.TestCase):
    def test_membership_convergence_and_restart(self):
        checker = MembershipChecker()
        nodes = {"n1", "n2"}
        rows = [dict(node_id=n, status="alive", incarnation=1) for n in nodes]
        for n in sorted(nodes):
            checker.process_event(dict(event="init", source=n, table=rows))
        self.assertTrue(checker.consistent(nodes, "alive"))
        for n in sorted(nodes):
            checker.process_event(dict(event="membership_changed", source=n,
                                       changes=[dict(node_id="n2", status="dead", incarnation=2)]))
            if n == "n1":
                self.assertFalse(checker.consistent(nodes))
        self.assertTrue(checker.consistent(nodes))
        self.assertFalse(checker.consistent(nodes, "alive"))
        checker.process_event(dict(event="init", source="n2", table=[]))
        self.assertEqual(checker.get_table("n2"), {})
        self.assertEqual(checker.get_table("n1")["n2"], ("dead", 2))

    def test_quota(self):
        checker = QuotaChecker()
        checker.process_event(dict(event="init", source="distributor"))
        checker.process_event(dict(event="init", source="n1", n=4, q=25))
        self.assertFalse(checker.matches({"n1", "n2"}, 4, 25))
        checker.process_event(dict(event="quota_changed", source="n1", n=3, q=33))
        self.assertTrue(checker.matches({"n1"}, 3, 33))

    def test_routing(self):
        checker = RoutingChecker()
        checker.process_event(dict(event="init", source="n1"))
        self.assertFalse(checker.initialized)
        checker.process_event(dict(event="init", source="distributor", routable_ids=[]))
        self.assertTrue(checker.initialized)
        checker.process_event(dict(event="routing_changed", source="distributor", routable_ids=["n2"]))
        self.assertEqual(checker.routable_ids, ["n2"])
        attempt = dict(event="forward_attempt", source="distributor", user_id="1",
                       request_id="101", node_id="n2")
        with redirect_stdout(StringIO()) as output:
            checker.process_event(attempt)
            checker.verbose = True
            checker.process_event(attempt)
        self.assertEqual(output.getvalue(), "[SEND] user=1 request=101 node=n2\n")
