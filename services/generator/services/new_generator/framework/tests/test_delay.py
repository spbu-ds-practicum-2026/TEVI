import unittest
from contextlib import redirect_stdout
from io import StringIO

from ..delay_checker import DelayChecker


class DelayTests(unittest.TestCase):
    def setUp(self):
        self.checker = DelayChecker()
        self.pair = {"n1", "n2"}

    def send(self, kind, ts, source="distributor", **fields):
        self.checker.process_event(dict(event=kind, source=source, ts_ns=ts, **fields))

    def member(self, node, ts, status="dead", inc=1, init=False):
        rows = [dict(node_id="n4", status=status, incarnation=inc)]
        if init:
            self.send("init", ts, node, table=rows)
        else:
            self.send("membership_changed", ts, node, changes=rows)

    def test_empty(self):
        self.assertEqual(self.checker.gossip(0, 100), [])
        self.assertEqual(self.checker.request_delays(0, 100), [])
        self.assertEqual(self.checker.sync("n4", "dead", self.pair, 0, 100), [])
        self.assertEqual(self.checker.route("n4", self.pair, 0, 100), [])

    def test_only_complete_successful_exchanges(self):
        for start, end, success in [(1, 12, True), (10, 14, True), (11, 19, False), (14, 20, True)]:
            self.send("gossip_exchange", end, "n1", started_at_ns=start,
                      target="distributor", success=success)
        self.assertEqual(self.checker.gossip(10, 20), [4])

    def test_admissions_before_attempts_in_delivery_order(self):
        for node, user, ts in [("n2", "1", 25), ("n1", "1", 29), ("n1", "2", 28),
                               ("n3", "1", 30), ("n4", "1", 15)]:
            self.send("admission", ts, node, user_id=user, request_id="r")
        for i, (node, user, ts) in enumerate([("n1", "1", 10), ("n2", "1", 20),
                                             ("n1", "2", 21), ("n3", "1", 22)], 1):
            self.send("forward_attempt", ts, user_id=user, request_id="r", node_id=node, attempt=i)
        self.assertEqual(self.checker.request_delays(10, 30), [5, 7, 19])

    def test_sync_uses_first_appearance_not_interval_start(self):
        self.member("n2", 40, "alive", 2)
        self.member("n3", 15, "alive", 2)
        self.member("n1", 20, "alive", 2, init=True)
        self.member("n1", 23, "alive", 2)
        self.assertEqual(self.checker.sync("n4", "alive", self.pair, 10, 41), [20])
        self.assertEqual(self.checker.sync("n4", "alive", self.pair, 10, 40), [])
        self.assertEqual(self.checker.sync("n4", "alive", self.pair, 22, 41), [])

    def test_replaced_and_incomplete_records(self):
        self.member("n1", 10)
        self.member("n1", 12, "alive", 2)
        self.member("n2", 14)
        self.member("n1", 15, "dead", 2)
        self.member("n2", 20, "dead", 2)
        self.assertEqual(self.checker.sync("n4", "dead", self.pair, 0, 20), [])
        self.assertEqual(self.checker.sync("n4", "dead", self.pair, 0, 21), [5])
        self.assertEqual(self.checker.sync("n4", "alive", self.pair, 0, 21), [])

    def test_route_uses_first_relevant_dead_and_persistent_exclusion(self):
        self.send("routing_changed", 20, routable_ids=["n1"])
        self.member("n2", 16)
        self.member("n3", 11)
        self.member("n1", 13)
        self.send("routing_changed", 1, routable_ids=["n1", "n4"])
        self.send("routing_changed", 30, routable_ids=["n1", "n4"])
        self.assertEqual(self.checker.route("n4", self.pair, 10, 30), [7])
        self.assertEqual(self.checker.route("n4", self.pair, 10, 31), [])

    def test_early_removal_and_late_forward(self):
        self.send("init", 0, routable_ids=["n4"])
        self.send("routing_changed", 12, routable_ids=[])
        self.member("n1", 20)
        self.assertEqual(self.checker.route("n4", self.pair, 10, 30), [0])
        self.send("forward_attempt", 17, node_id="n4")
        self.assertEqual(self.checker.route("n4", self.pair, 10, 30), [])

    def test_route_signed_difference_and_output(self):
        for excluded, raw, delay in [(15, "-0.000000005", 0), (20, "+0.000000000", 0),
                                     (25, "+0.000000005", 5)]:
            with self.subTest(excluded=excluded):
                self.checker = DelayChecker()
                self.send("routing_changed", excluded, routable_ids=["n1"])
                self.member("n2", 22)
                self.member("n1", 20)
                self.send("routing_changed", 9, routable_ids=["n1", "n4"])
                with redirect_stdout(StringIO()) as output:
                    result = self.checker.route("n4", self.pair, 10, 30, stage=4)
                self.assertEqual(result, [delay])
                self.assertEqual(output.getvalue().splitlines(), [
                    "[D_ROUTE] stage=4 node=n4",
                    f"  Excluded at: {excluded} ns",
                    "  Dead at: 20 ns",
                    f"  Raw difference: {raw} s",
                    f"  D_route: {delay / 1e9:.9f} s",
                ])

    def test_init_is_not_an_exclusion(self):
        self.send("routing_changed", 5, routable_ids=["n4"])
        self.send("init", 12, routable_ids=[])
        self.member("n1", 18)
        self.assertEqual(self.checker.route("n4", self.pair, 10, 20), [])

    def test_route_does_not_reuse_prior_failure_or_initial_quarantine(self):
        self.send("init", 1, routable_ids=[])
        self.send("routing_changed", 2, routable_ids=["n1"])
        self.member("n1", 3)
        self.assertEqual(self.checker.route("n4", self.pair, 1, 4), [])
        self.send("routing_changed", 4, routable_ids=["n4"])
        self.send("routing_changed", 5, routable_ids=[])
        self.member("n2", 6)
        self.send("routing_changed", 7, routable_ids=["n4"])
        self.member("n1", 10, "alive", 2)
        self.member("n1", 12, "dead", 2)
        self.assertEqual(self.checker.route("n4", self.pair, 10, 15), [])
        self.send("routing_changed", 15, routable_ids=[])
        self.send("forward_attempt", 20, node_id="n4")
        self.assertEqual(self.checker.route("n4", self.pair, 10, 20), [3])
