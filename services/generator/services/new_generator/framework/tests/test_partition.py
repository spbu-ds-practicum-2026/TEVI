import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

from ... import network_partition
from ...network_partition import NetworkPartition
from ...partition_scenarios import ScenarioT06, check_continuity, check_quarantines
from ..checkers import (
    ActiveGroupChecker, MembershipChecker, QuarantineChecker, QuotaChecker, RoutingChecker,
    check_group_hold,
)

NODES = {"n1", "n2", "n3", "n4"}
PAIRS = [{"n1", "n2"}, {"n3", "n4"}]
SECOND = 1_000_000_000


def event(kind, ts=1, **fields):
    return dict(event=kind, source="distributor", ts_ns=ts, **fields)


class NetworkTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.network = NetworkPartition(("docker", "compose", "-p", "test"), NODES)
        self.network._targets = {n: (100 + i, f"/net/{i}", f"10.0.0.{i}")
                                 for i, n in enumerate(sorted(NODES), 1)}
        self.iptables = AsyncMock()
        self.network._iptables = self.iptables

    def test_symmetric_cross_group_rules(self):
        blocks = self.network.blocks(PAIRS)
        self.assertEqual(len(blocks), 8)
        self.assertEqual(blocks, {(y, x) for x, y in blocks})
        self.assertFalse(any({x, y} <= g for x, y in blocks for g in PAIRS))
        self.assertEqual(len(self.network.blocks([{n} for n in NODES])), 12)
        self.assertEqual(self.network.blocks([NODES]), set())

    async def test_invalid_partition_before_commands(self):
        for groups in ([], [NODES, set()], [NODES, {"n2"}], [{"n1"}], [NODES | {"n5"}]):
            with self.assertRaises(ValueError):
                await self.network.partition(groups)
        self.iptables.assert_not_awaited()

    async def test_add_before_remove_and_restore(self):
        await self.network.partition(PAIRS)
        self.iptables.reset_mock()
        await self.network.partition(PAIRS)
        self.iptables.assert_not_awaited()
        await self.network.partition([{"n1", "n3", "n4"}, {"n2"}])
        self.assertEqual([c.args[1] for c in self.iptables.await_args_list], ["-A"] * 2 + ["-D"] * 4)
        self.iptables.reset_mock()
        await self.network.restore()
        self.assertFalse(self.network._blocked)
        self.assertEqual(self.iptables.await_count, 12)
        for call in self.iptables.await_args_list:
            self.assertIn(self.network.chain, call.args)
        await self.network.restore()
        self.assertEqual(self.iptables.await_count, 12)

    async def test_partial_install_rollback(self):
        async def fail(node, operation, *args):
            if operation == "-A" and node == "n2":
                raise RuntimeError("injected")
        self.iptables.side_effect = fail
        with self.assertRaisesRegex(RuntimeError, "injected"):
            await self.network.partition(PAIRS)
        self.assertFalse(self.network._chains)
        self.assertFalse(self.network._blocked)

    async def test_cancel_during_insertion_restores_chains(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def insert(node, operation, *args):
            if operation == "-I" and node == "n1":
                started.set()
                await release.wait()

        self.iptables.side_effect = insert
        task = asyncio.create_task(self.network.partition(PAIRS))
        await asyncio.wait_for(started.wait(), 2)
        task.cancel()
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.network._chains)
        self.assertFalse(self.network._linked)
        self.iptables.assert_any_await("n1", "-D", "OUTPUT", "-j", self.network.chain)

    async def test_wrong_project_rejected(self):
        info = {"Config": {"Labels": {"com.docker.compose.project": "other"}},
                "NetworkSettings": {}, "State": {"Pid": 123}}
        with (patch.object(network_partition.shutil, "which", return_value="/bin/mock"),
              patch.object(network_partition, "_run", side_effect=["", "id", json.dumps([info])])):
            with self.assertRaisesRegex(RuntimeError, "проект"):
                await self.network.preflight()
        self.iptables.assert_not_awaited()

    async def test_guarded_namespace_and_noninteractive_sudo(self):
        network = NetworkPartition(("docker", "compose", "-p", "test"), NODES)
        network._targets = self.network._targets
        with patch.object(network_partition, "_run") as run:
            await network._iptables("n2", "-S", "OUTPUT")
        args = run.await_args.args
        self.assertEqual(args[:6], ("sudo", "-n", "nsenter", "-t", "102", "-n"))
        self.assertEqual(args[-3:], ("/net/2", "-S", "OUTPUT"))


class GroupTests(unittest.TestCase):
    def test_local_agreement_and_different_incarnations_across_groups(self):
        m = MembershipChecker()
        q = QuotaChecker()
        for i, group in enumerate(PAIRS):
            table = [dict(node_id=n, status="alive" if n in group else "dead", incarnation=i)
                     for n in NODES]
            for n in group:
                init = dict(event="init", source=n, generation=1, ts_ns=1, n=2, q=50, table=table)
                m.process_event(init)
                q.process_event(init)
        self.assertTrue(m.consistent_groups(PAIRS))
        self.assertFalse(m.consistent(NODES))
        self.assertTrue(q.matches_groups(PAIRS, 100))
        self.assertFalse(q.matches_groups([NODES], 100))
        m.process_event(dict(event="membership_changed", source="n1", ts_ns=2,
                             changes=[dict(node_id="n2", status="alive", incarnation=99)]))
        self.assertFalse(m.consistent_groups(PAIRS))
        for n in PAIRS[0]:
            q.process_event(dict(event="quota_changed", source=n, n=1, q=100, ts_ns=3))
        self.assertTrue(q.matches_groups([{"n1"}, {"n2"}, PAIRS[1]], 100))

    def test_staggered_hold_and_recovery(self):
        m = MembershipChecker()
        m.process_event(dict(event="init", source="n1", ts_ns=0, generation=1, table=[]))
        for ts, n in [(1, "n3"), (3, "n4")]:
            m.process_event(dict(event="membership_changed", source="n1", ts_ns=ts * SECOND,
                                 changes=[dict(node_id=n, status="dead", incarnation=1)]))
        def check(n, ts):
            return check_group_hold(m, "n1", NODES, dict(n=n, ts_ns=ts), 13)
        self.assertEqual(check(3, 14 * SECOND), {"n3": 13})
        with self.assertRaisesRegex(AssertionError, "T_hold"):
            check(2, 16 * SECOND - 1_000_001)
        self.assertEqual(check(2, 16 * SECOND), {"n3": 15, "n4": 13})
        m.process_event(dict(event="membership_changed", source="n1", ts_ns=17 * SECOND,
                             changes=[dict(node_id="n3", status="alive", incarnation=2)]))
        with self.assertRaisesRegex(AssertionError, "недостаточно"):
            check(2, 18 * SECOND)

    def test_attempt_checks_snapshot_not_final_state(self):
        for group, routes in [(["n1"], ["n1", "n2"]), (["n1", "n2"], ["n1"])]:
            routing = RoutingChecker()
            routing.process_event(event("init", active_group=group, routable_ids=routes))
            routing.process_event(event("forward_attempt", node_id="n2", request_id="x"))
            routing.process_event(event("active_group_changed", active_group=["n1", "n2"]))
            routing.process_event(event("routing_changed", routable_ids=["n1", "n2"]))
            with self.assertRaisesRegex(AssertionError, "пересылка"):
                routing.check_attempts()

    def test_intermediate_group_changes_preserved(self):
        active = ActiveGroupChecker()
        for ts, group in enumerate([[], ["n3", "n4"], ["n4"], [], ["n4", "n1"]]):
            active.process_event(event("active_group_changed" if ts else "init", ts, active_group=group))
        self.assertEqual(len(active.history), 5)
        check_continuity(active.history)
        active.process_event(event("active_group_changed", 5, active_group=[]))
        active.process_event(event("active_group_changed", 6, active_group=["n2", "n3"]))
        with self.assertRaisesRegex(AssertionError, "преемственность"):
            check_continuity(active.history)

    def test_remaining_member_keeps_quarantine(self):
        routing, quarantine = RoutingChecker(), QuarantineChecker(13)
        def emit(e):
            routing.process_event(e)
            quarantine.process_event(e)
        for node in ("n1", "n2"):
            emit(event("quarantine_started", 0, node_id=node, deadline_ns=13 * SECOND))
        emit(event("active_group_changed", 1, active_group=["n1", "n2"]))
        emit(event("quarantine_ended", 2, node_id="n2", reason="removed"))
        emit(event("active_group_changed", 3, active_group=["n1"]))
        emit(event("quarantine_ended", 13 * SECOND, node_id="n1", reason="expired"))
        check_quarantines(routing, quarantine)
        emit(event("quarantine_started", 14 * SECOND, node_id="n1", deadline_ns=27 * SECOND))
        with self.assertRaisesRegex(AssertionError, "перезапуск"):
            check_quarantines(routing, quarantine)

    def test_missing_quarantine(self):
        routing = RoutingChecker()
        routing.process_event(event("active_group_changed", active_group=["n1"]))
        with self.assertRaises(AssertionError):
            check_quarantines(routing, QuarantineChecker(13))


class TopologyTests(unittest.IsolatedAsyncioTestCase):
    async def test_t06_uses_actual_winners(self):
        for pair in PAIRS:
            for winner in pair:
                scenario = ScenarioT06(dict(n0=4, nodes=NODES, T=5, T_grace=8, L=100),
                                       AsyncMock(), "http://localhost/v1/check", ())
                self.addAsyncCleanup(scenario.generator.close)
                chosen = {winner}
                triple = chosen | (NODES - pair)
                scenario._stage = AsyncMock(side_effect=[pair, chosen, triple])
                await scenario._split()
                _, second, third = scenario._stage.await_args_list
                self.assertEqual(second.args[0][-1], NODES - pair)
                self.assertIn(chosen, second.args[1])
                self.assertEqual(third.args, ([triple, pair - chosen], [triple]))
