import asyncio
import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import AsyncMock, patch

from ...scenario_t02 import ScenarioT02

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

    def test_independent_peaks_in_disjoint_windows(self):
        self.admit(0)
        self.admit(1_000_000_000)
        self.admit(2_000_000_001, node="n2")
        self.admit(2_000_000_001, node="n2")
        self.admit(0, user="2", node="n3")
        self.assertEqual(self.checker.get_max_by_node(1), {"n1": 2, "n2": 2})
        self.assertEqual(self.checker.get_max_by_node("2"), {"n3": 1})
        self.assertEqual(self.checker.get_max_by_node("unknown"), {})

    def test_late_event_changes_only_its_node_peak(self):
        self.admit(3_000_000_000, node="n2")
        self.admit(1_000_000_001)
        self.admit(0)
        self.assertEqual(self.checker.get_max_by_node(1), {"n1": 1, "n2": 1})
        self.admit(1)
        self.assertEqual(self.checker.get_max_by_node(1), {"n1": 2, "n2": 1})


class FinalLimitsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        config = dict(nodes=["n1", "n2", "n3"], n0=3, L=100, T=5)
        self.scenario = ScenarioT02(config, AsyncMock(), "http://localhost/v1/check")
        self.addAsyncCleanup(self.scenario.generator.close)

    def admit(self, user, ts, counts):
        for index, count in enumerate(counts, 1):
            for i in range(count):
                request = f"{user}-{ts}-{index}-{i}"
                self.scenario.requests[user].add(request)
                self.scenario.limits.process_event(dict(
                    event="admission", source=f"n{index}", ts_ns=ts,
                    user_id=user, request_id=request,
                ))

    async def test_local_violation_even_when_global_peak_equals_q(self):
        self.admit("1", 0, (33, 33, 33))
        self.admit("2", 0, (34, 32, 33))
        self.assertEqual(self.scenario.limits.get_max("2"), 99)
        with redirect_stdout(StringIO()), self.assertRaisesRegex(AssertionError, "user=2 n1=34"):
            self.scenario._check_final_limits()

    async def test_late_extra_admission_after_first_stage(self):
        scenario = self.scenario

        def start(user):
            ts = 10_000_000_000 if scenario.stage == 4 else 0
            self.admit(user, ts, (33, 33, 33))
            scenario.responses[user, 429] = 1
            if scenario.stage == 2:
                scenario.independent = True

        queue = asyncio.Queue()
        scenario.collector.next_event.side_effect = queue.get

        def stop():
            # The final log line belongs to an earlier window, outside stage 4.
            queue.put_nowait(dict(event="admission", source="n1", ts_ns=1,
                                  user_id="1", request_id="late"))
            queue.put_nowait(None)

        scenario.collector.stop.side_effect = stop
        with (patch.object(scenario, "_ready", return_value=True),
              patch.object(scenario.generator, "start", side_effect=start),
              patch("asyncio.sleep", new_callable=AsyncMock),
              redirect_stdout(StringIO()) as output):
            with self.assertRaises(AssertionError) as error:
                await scenario.run()
        self.assertIn("[PASS] Этап 1", output.getvalue())
        self.assertIn("[PASS] Этап 4", output.getvalue())
        self.assertIn("максимум 100, ожидалось Q=99", str(error.exception))
        self.assertIn("user=1 n1=34", str(error.exception))
        self.assertNotIn("[PASS] Локальные квоты", output.getvalue())


class StateTests(unittest.TestCase):
    def test_membership_convergence_and_restart(self):
        checker = MembershipChecker()
        nodes = {"n1", "n2"}
        rows = [dict(node_id=n, status="alive", incarnation=1) for n in nodes]
        for n in sorted(nodes):
            checker.process_event(dict(event="init", source=n, ts_ns=1, generation=1, table=rows))
        self.assertTrue(checker.consistent(nodes, "alive"))
        for n in sorted(nodes):
            checker.process_event(dict(event="membership_changed", source=n, ts_ns=2,
                                       changes=[dict(node_id="n2", status="dead", incarnation=2)]))
            if n == "n1":
                self.assertFalse(checker.consistent(nodes))
        self.assertTrue(checker.consistent(nodes))
        self.assertFalse(checker.consistent(nodes, "alive"))
        checker.process_event(dict(event="init", source="n2", ts_ns=3, generation=2, table=[]))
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
