import unittest
from contextlib import redirect_stdout
from datetime import datetime
from io import StringIO
from unittest.mock import AsyncMock, patch

from ...generator import RequestResult
from ...node_failure import ScenarioT03, ScenarioT04
from ..checkers import MembershipChecker, QuarantineChecker, QuotaChecker, RoutingChecker, check_hold

SECOND = 1_000_000_000


def member(ts, status, inc, generation=None):
    row = dict(node_id="n4", status=status, incarnation=inc)
    if generation is not None:
        return dict(event="init", source="n1", ts_ns=ts, n=4, q=25, generation=generation, table=[row])
    return dict(event="membership_changed", source="n1", ts_ns=ts, changes=[row])


def distributor(event, ts, **data):
    return dict(event=event, source="distributor", ts_ns=ts, **data)


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.members = MembershipChecker()
        for event in (member(0, "alive", 1, 5), member(SECOND, "dead", 1),
                      member(16 * SECOND, "alive", 2), member(18 * SECOND, "dead", 2)):
            self.members.process_event(event)

    def test_restart_preserves_history(self):
        self.members.process_event(member(20 * SECOND, "alive", 3, 6))
        self.assertEqual(self.members.get_table("n1"), {"n4": ("alive", 3)})
        self.assertEqual(self.members.generations["n1"], 6)
        self.assertEqual([e["generation"] for e in self.members.inits["n1"]], [5, 6])
        self.assertEqual([e.incarnation for e in self.members.history["n1", "n4"]], [1, 1, 2, 2, 3])
        self.assertIsNone(self.members.dead_since("n1", "n4", 21 * SECOND))

    def test_match_each_raise_to_its_own_dead(self):
        checker = QuotaChecker()
        for ts, n in [(0, 4), (14, 3), (16, 4), (32, 3)]:
            checker.process_event(dict(event="quota_changed" if ts else "init",
                                       source="n1", ts_ns=ts * SECOND, n=n, q=100 // n))
        durations = [check_hold(self.members, "n1", "n4", e["ts_ns"], 13)
                     for e in checker.history["n1"] if e["q"] == 33]
        self.assertEqual(durations, [13, 14])

    def test_alive_breaks_dead_interval(self):
        with self.assertRaisesRegex(AssertionError, "нет Dead"):
            check_hold(self.members, "n1", "n4", 17 * SECOND, 13)

    def test_tolerance_is_bounded(self):
        check_hold(self.members, "n1", "n4", 14 * SECOND - 1_000_000, 13)
        with self.assertRaisesRegex(AssertionError, "T_hold"):
            check_hold(self.members, "n1", "n4", 14 * SECOND - 1_000_001, 13)

    def test_different_source_delivery_orders(self):
        for before in (True, False):
            checker = MembershipChecker()
            quota = QuotaChecker()
            events = [member(0, "alive", 1, 5), member(SECOND, "dead", 1),
                      dict(event="quota_changed", source="n1", ts_ns=14 * SECOND, n=3, q=33)]
            events.insert(0 if before else 3, dict(member(10, "alive", 2, 7), source="n4"))
            for event in events:
                checker.process_event(event)
                quota.process_event(event)
            ts = quota.history["n1"][-1]["ts_ns"]
            self.assertEqual(check_hold(checker, "n1", "n4", ts, 13), 13)


class QuarantineTests(unittest.TestCase):
    def setUp(self):
        self.checker = QuarantineChecker(13)
        self.checker.process_event(distributor("quarantine_started", 4 * SECOND,
                                               node_id="n4", deadline_ns=15 * SECOND))

    def end(self, ts, reason):
        self.checker.process_event(distributor("quarantine_ended", ts, node_id="n4", reason=reason))

    def test_early_expiration(self):
        with self.assertRaisesRegex(AssertionError, "до срока"):
            self.end(15 * SECOND - 1, "expired")

    def test_exact_expiration_and_logical_start(self):
        self.assertEqual(self.checker.current["n4"].start_ns, 2 * SECOND)
        self.end(15 * SECOND, "expired")
        self.assertFalse(self.checker.current)
        self.assertEqual(self.checker.history["n4"][0].end_ns, 15 * SECOND)

    def test_removal_then_return(self):
        self.end(5 * SECOND, "removed")
        self.checker.process_event(distributor("quarantine_started", 6 * SECOND,
                                               node_id="n4", deadline_ns=19 * SECOND))
        self.assertEqual(self.checker.history["n4"][0].reason, "removed")
        self.assertEqual(self.checker.current["n4"].start_ns, 6 * SECOND)

    def test_attempt_in_quarantine(self):
        routing = RoutingChecker()
        self.end(16 * SECOND, "expired")
        period = self.checker.history["n4"][0]
        for ts in (SECOND, period.end_ns):
            routing.process_event(distributor("forward_attempt", ts, node_id="n4", request_id="1"))
        routing.check_no_attempts("n4", period.start_ns, period.end_ns)
        for ts in (period.start_ns, period.deadline_ns + 1):
            routing.process_event(distributor("forward_attempt", ts, node_id="n4", request_id="2"))
            with self.assertRaisesRegex(AssertionError, "пересылка"):
                routing.check_no_attempts("n4", ts, period.end_ns)

    def test_routing_without_sends(self):
        routing = RoutingChecker(show_changes=True)
        with redirect_stdout(StringIO()) as output:
            routing.process_event(distributor("routing_changed", 10, routable_ids=["n1", "n2"]))
            routing.process_event(distributor("forward_attempt", 20, node_id="n1", request_id="3"))
        self.assertEqual(output.getvalue(), "[ROUTING] n1, n2\n")
        self.assertEqual(routing.history[-1]["ts_ns"], 10)


class LifecycleTests(unittest.IsolatedAsyncioTestCase):
    def scenario(self, cls):
        config = dict(nodes=["n1", "n2", "n3", "n4"], n0=4, L=100, T=5, T_grace=8)
        scenario = cls(config, AsyncMock(), "http://localhost/v1/check", ("docker", "compose"))
        self.addAsyncCleanup(scenario.generator.close)
        scenario.membership.verbose = False
        scenario.membership.process_event(dict(member(0, "alive", 1, 1), source="n4"))
        scenario.initial_inits = scenario.initial_generation = scenario.dead_incarnation = 1
        return scenario

    async def test_restart_requires_new_generation(self):
        scenario = self.scenario(ScenarioT03)
        with self.assertRaises(AssertionError):
            scenario._check_process()
        scenario.membership.process_event(dict(member(100, "alive", 2, 2), source="n4"))
        scenario._check_process()

    async def test_resume_requires_refutation_without_restart(self):
        scenario = self.scenario(ScenarioT04)
        with self.assertRaises(AssertionError):
            scenario._check_process()
        scenario.membership.process_event(dict(member(100, "alive", 2), source="n4"))
        scenario._check_process()
        scenario.membership.process_event(dict(member(110, "alive", 3, 2), source="n4"))
        with self.assertRaises(AssertionError):
            scenario._check_process()

    async def test_command_error_propagates(self):
        scenario = self.scenario(ScenarioT04)
        with patch("asyncio.create_subprocess_exec", new_callable=AsyncMock) as command:
            command.return_value.wait.return_value = 1
            with self.assertRaisesRegex(RuntimeError, "pause node4"):
                await scenario._action("pause")

    async def test_service_requires_matching_user_and_request_after_boundary(self):
        for cls in (ScenarioT03, ScenarioT04):
            scenario = self.scenario(cls)
            self.assertEqual(scenario.users, ("1", "2", "3"))
            for user in scenario.users:
                scenario.process_event(dict(event="admission", source="n4", ts_ns=12,
                                            user_id=user, request_id="same"))
            for user in ("1", "2"):
                scenario.process_result(RequestResult(datetime.now(), user, "same", 200))
            scenario.process_result(RequestResult(datetime.now(), "3", "same", 429))
            self.assertFalse(scenario._served({"n4"}, 12))
            scenario.process_result(RequestResult(datetime.now(), "3", "same", 200))
            self.assertTrue(scenario._served({"n4"}, 12))
            self.assertFalse(scenario._served({"n4"}, 13))
            self.assertFalse(scenario._served({"n1"}, 12))
