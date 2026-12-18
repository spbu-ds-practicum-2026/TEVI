import asyncio
import json
import logging
from unittest.mock import AsyncMock, Mock

import pytest

from app.services.membership.detector import FailureDetector
from app.services.membership.membership_table import MembershipTable, Status
from app.services.rate_limiter.quota_calculator import QuotaCalculator

SECOND = 1_000_000_000


@pytest.fixture
def cluster():
    now = [0]
    table = MembershipTable(
        self_id="n1",
        nodes={"n1": "node1:8080", "n2": "node2:8080"},
        clock_ns=lambda: now[0],
        wall_ms=lambda: 1234,
        protect_s=2.0,
        pause_gap_s=3,
    )
    table.init_from_config()
    return table, now


def test_merge_uses_incarnation_then_status_and_preserves_death_timestamp(cluster):
    table, now = cluster
    dead = {"node_id": "n2", "status": "dead", "incarnation": 2, "ready": False}
    now[0] = 10
    table.merge([dead])

    now[0] = 20
    table.merge([dead, {**dead, "status": "alive"}, {**dead, "incarnation": 1}])
    peer = next(entry for entry in table.read_membership() if entry.node_id == "n2")
    assert peer.status == Status.DEAD
    assert peer.dead_since_ns == 10
    assert table.alive_ids() == []

    table.merge([{**dead, "status": "alive", "incarnation": 3, "ready": True}])
    peer = next(entry for entry in table.read_membership() if entry.node_id == "n2")
    assert peer.status == Status.ALIVE
    assert peer.dead_since_ns is None
    assert table.alive_ids() == ["n2"]


def test_merge_does_not_add_unknown_node_or_override_own_record(cluster):
    table, _ = cluster
    table.merge(
        [
            {"node_id": "n1", "status": "dead", "incarnation": 1235, "ready": True},
            {"node_id": "n3", "status": "alive", "incarnation": 1, "ready": True},
        ],
    )

    entries = {entry.node_id: entry for entry in table.snapshot()}
    assert set(entries) == {"n1", "n2"}
    assert entries["n1"].status == Status.ALIVE
    assert entries["n1"].incarnation == 1234
    assert entries["n1"].ready

def test_protective_hold_expires_at_deadline(cluster):
    table, now = cluster
    now[0] = 2 * SECOND - 1
    assert not table.self_ready()
    now[0] = 2 * SECOND
    assert table.self_ready()

def test_pause_does_not_restart_protective_hold(cluster):
    table, now = cluster
    now[0] = 4 * SECOND            # разрыв тиков
    assert table.self_ready()      # выдержка не перезапускается

def test_membership_changed_one_event_per_merge(caplog):
    now = [0]
    table = MembershipTable(
        self_id="n1",
        nodes={"n1": "node1:8080", "n2": "node2:8080", "n3": "node3:8080"},
        clock_ns=lambda: now[0],
        wall_ms=lambda: 1234,
        protect_s=2.0,
        pause_gap_s=3,
    )
    table.init_from_config()
    with caplog.at_level(logging.INFO, logger="events"):
        table.merge([
            {"node_id": "n2", "status": "suspect", "incarnation": 1, "ready": True},
            {"node_id": "n3", "status": "dead", "incarnation": 2, "ready": False},
        ])
    ev = [json.loads(r.getMessage()) for r in caplog.records if r.name == "events"]
    assert len(ev) == 1
    assert ev[0]["event"] == "membership_changed" and ev[0]["source"] == "n1"
    assert {c["node_id"] for c in ev[0]["changes"]} == {"n2", "n3"}

def test_membership_changed_silent_on_identical(cluster, caplog):
    table, now = cluster
    row = {"node_id": "n2", "status": "dead", "incarnation": 2, "ready": False}
    table.merge([row])
    caplog.clear()
    with caplog.at_level(logging.INFO, logger="events"):
        table.merge([row])
    assert [r for r in caplog.records if r.name == "events"] == []

def test_membership_changed_incarnation_only(cluster, caplog):
    table, now = cluster
    with caplog.at_level(logging.INFO, logger="events"):
        table.merge([{"node_id": "n2", "status": "alive", "incarnation": 5, "ready": True}])
    ev = [json.loads(r.getMessage()) for r in caplog.records if r.name == "events"]
    assert len(ev) == 1 and ev[0]["changes"][0]["incarnation"] == 5


@pytest.mark.parametrize("self_index", [0, 2, 3])
def test_merge_publishes_recovery_and_refutation_before_quota(caplog, self_index):
    nodes = {f"n{i}": f"node{i}:8080" for i in range(1, 5)}
    now = 0
    table = MembershipTable(self_id="n3", nodes=nodes, clock_ns=lambda: now, wall_ms=lambda: 7)
    table.init_from_config()
    gossip = AsyncMock()
    detector = FailureDetector(table, Mock(), gossip, self_id="n3", nodes=nodes, clock_ns=lambda: now)
    table.on_self_suspect = detector.refute
    table.mark_dead("n1")
    table.mark_dead("n2")
    now = 13 * SECOND + 1
    calculator = QuotaCalculator(100, 4, table.read_membership, 13 * SECOND)
    assert calculator.quota_ns(now) == (2, 50)

    def state():
        return {e.node_id: (e.status.name.lower(), e.incarnation) for e in table.snapshot()}

    replay = state()
    observed = []

    def observe():
        events = [json.loads(r.getMessage()) for r in caplog.records if r.name == "events"]
        assert len(events) == 1 and events[0]["event"] == "membership_changed"
        changes = events[0]["changes"]
        assert len(changes) == 4
        for row in changes:
            replay[row["node_id"]] = (row["status"], row["incarnation"])
        assert replay == state()
        observed.append(calculator.quota_ns(now))

    table.on_membership_change = observe
    remote = [dict(node_id=i, status="alive", incarnation=7) for i in nodes if i != "n3"]
    remote.insert(self_index, dict(node_id="n3", status="dead", incarnation=7))

    async def scenario():
        table.merge(remote)
        assert observed == [(4, 25)]
        table.merge(remote)
        await asyncio.sleep(0)

    caplog.clear()
    with caplog.at_level(logging.INFO, logger="events"):
        asyncio.run(scenario())
    assert replay["n3"] == ("alive", 8)
    assert observed == [(4, 25)]
    assert len([r for r in caplog.records if r.name == "events"]) == 1
    gossip.push_self.assert_awaited_once_with()


def test_standalone_changes_and_final_value_per_node(cluster, caplog):
    table, _ = cluster
    calls = []

    def observe():
        calls.append(sum(r.name == "events" for r in caplog.records))

    table.on_membership_change = observe
    with caplog.at_level(logging.INFO, logger="events"):
        table.merge([dict(node_id="n2", status="alive", incarnation=i) for i in (1, 2)])
        table.mark_suspect("n2")
        table.mark_dead("n2")
        table.mark_dead("n2")
        assert table.refute_self(1234)
        assert not table.refute_self(1234)
    assert calls == [1, 2, 3, 4]
    assert [json.loads(r.getMessage())["changes"] for r in caplog.records if r.name == "events"] == [
        [dict(node_id="n2", status="alive", incarnation=2)],
        [dict(node_id="n2", status="suspect", incarnation=2)],
        [dict(node_id="n2", status="dead", incarnation=2)],
        [dict(node_id="n1", status="alive", incarnation=1235)],
    ]
