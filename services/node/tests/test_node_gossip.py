import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from app.services.membership.gossip import GossipService
from app.services.membership.membership_table import MembershipTable
from app.transport import TransportError

NODES = {"n1": "node1:8080", "n2": "node2:8080", "n3": "node3:8080"}
PEER = {
    "node_id": "n2",
    "addr": NODES["n2"],
    "status": "dead",
    "incarnation": 2,
    "ready": False,
}


def test_incoming_gossip_merges_valid_entries_and_excludes_local_timestamps():
    table = MembershipTable(self_id="n1", nodes=NODES, clock_ns=lambda: 10)
    table.init_from_config()
    gossip = GossipService(table, Mock(), self_id="n1", nodes=NODES)

    result = asyncio.run(
        gossip.on_gossip(
            {
                "sender": "n2",
                "table": [
                    {**PEER, "dead_since_ns": 81},
                    {"node_id": "n3", "status": "alive", "incarnation": "invalid"},
                    {"node_id": "n3", "status": "unknown", "incarnation": 99},
                ],
            },
        ),
    )

    wire = {entry["node_id"]: entry for entry in result["table"]}
    assert wire["n2"] == PEER
    assert wire["n3"]["incarnation"] == 0
    assert wire["n1"]["ready"] is True
    assert {"quarantine_until_ns", "dead_since_ns"}.isdisjoint(wire["n1"])
    view = {entry.node_id: entry for entry in table.read_membership()}
    assert view["n2"].dead_since_ns == 10


def test_gossip_round_merges_peer_reply_and_versions_distributor_message():
    table = Mock(spec=MembershipTable)
    table.snapshot.return_value = []
    table.alive_ids.return_value = ["n2", "missing"]

    async def reply(addr, path, payload, *, timeout_s):
        if addr == NODES["n2"]:
            return {"table": [PEER]}
        return {"table": []}

    transport = Mock()
    transport.post = AsyncMock(side_effect=reply)
    gossip = GossipService(
        table, transport, self_id="n1", nodes=NODES, distributor_addr="dist:8080",
        f=1, gossip_timeout_s=0.25, generation=4, clock_ns=lambda: 1000,
    )
    asyncio.run(gossip._round())
    assert transport.post.await_count == 2
    transport.post.assert_any_await(
        NODES["n2"], "/internal/gossip", {"sender": "n1", "table": []}, timeout_s=0.25,
    )
    dist = [c for c in transport.post.await_args_list if c.args[0] == "dist:8080"]
    assert len(dist) == 1
    payload = dist[0].args[2]
    assert payload["sender"] == "n1" and payload["table"] == []
    assert payload["version"]["generation"] == 4
    assert isinstance(payload["version"]["issued_at_ns"], int)
    table.merge.assert_called_once_with([PEER])


def test_failed_gossip_keeps_membership_untouched():
    table = Mock(spec=MembershipTable)
    table.snapshot.return_value = []
    table.alive_ids.return_value = ["n2"]
    transport = Mock()
    transport.post = AsyncMock(
        side_effect=TransportError("unreachable:8080", "/internal/gossip", "offline"),
    )
    gossip = GossipService(table, transport, self_id="n1", nodes=NODES,
                           distributor_addr="dist:8080")
    asyncio.run(gossip._round())
    assert transport.post.await_count == 2
    table.merge.assert_not_called()
    table.mark_suspect.assert_not_called()
    assert transport.post.await_args_list[0].args[0] == "dist:8080"


@pytest.mark.parametrize("method", ["_round", "push_self"])
@pytest.mark.parametrize("offline", [False, True])
def test_version_and_snapshot_precede_distributor_then_peers(method, offline):
    order = []
    table = Mock(spec=MembershipTable)
    table.alive_ids.return_value = ["n2"]
    table.snapshot.side_effect = lambda: order.append("snapshot") or [PEER]

    async def post(addr, path, payload, *, timeout_s):
        order.append(addr)
        assert payload["table"] == [PEER]
        if addr == "dist":
            assert payload["version"] == {"generation": 7, "issued_at_ns": 10}
            await asyncio.sleep(0)
            order.append("distributor finished")
            if offline:
                raise TransportError(addr, path, "offline")
            return {"table": [{**PEER, "incarnation": 999}]}
        assert "version" not in payload
        return {"table": [PEER]}

    transport = Mock(post=AsyncMock(side_effect=post))
    service = GossipService(
        table, transport, self_id="n1", nodes=NODES, distributor_addr="dist",
        generation=7, clock_ns=lambda: order.append("clock") or 10,
    )
    asyncio.run(getattr(service, method)())
    assert order == ["clock", "snapshot", "clock", "dist", "distributor finished",
                     "clock", "clock", NODES["n2"], "clock"]
    table.merge.assert_called_once_with([PEER])


def test_version_waits_for_next_actual_clock_reading():
    ticks = iter([0, 0, 5])
    service = GossipService(Mock(), Mock(), self_id="n1", nodes=NODES, clock_ns=ticks.__next__)
    assert service.make_version()["issued_at_ns"] == 0
    assert service.make_version()["issued_at_ns"] == 5


@pytest.mark.parametrize("loop, round_method, expected", [
    ("run", "_round", [0.3, 0.0, 0.4]),
    ("reprobe_run", "_reprobe_round", [0.8, 0.0, 0.9]),
])
def test_period_accounts_for_round_duration_without_backlog(monkeypatch, loop, round_method, expected):
    ticks = iter([0, 200_000_000, 500_000_000, 1_700_000_000, 1_700_000_000, 1_800_000_000])
    service = GossipService(Mock(), Mock(), self_id="n1", nodes=NODES,
                            g_s=0.5, t_reprobe_s=1.0, clock_ns=ticks.__next__)
    calls = []

    async def run_round():
        calls.append("round")

    async def sleep(delay):
        calls.append(delay)
        if len(calls) == 6:
            raise asyncio.CancelledError

    monkeypatch.setattr(service, round_method, run_round)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(getattr(service, loop)())
    assert calls[::2] == ["round"] * 3
    assert calls[1::2] == pytest.approx(expected)


def test_exchange_ends_after_merge_and_records_transport_failure(caplog):
    import json
    import logging

    now = 10
    table = Mock(spec=MembershipTable)

    async def post(addr, *args, **kwargs):
        nonlocal now
        now += 1
        if addr == "dist":
            raise TransportError(addr, "/internal/gossip", "offline")
        return {"table": [PEER]}

    def merge(rows):
        nonlocal now
        now += 5

    table.merge.side_effect = merge
    table.snapshot.return_value = []
    service = GossipService(table, Mock(post=post), self_id="n1", nodes=NODES,
                            distributor_addr="dist", clock_ns=lambda: now)
    with caplog.at_level(logging.INFO, logger="events"):
        asyncio.run(service._broadcast(["n2"]))
    events = [json.loads(r.message) for r in caplog.records if r.name == "events"]
    assert events == [
        dict(event="gossip_exchange", source="n1", target="distributor",
             started_at_ns=10, ts_ns=11, success=False),
        dict(event="gossip_exchange", source="n1", target="n2",
             started_at_ns=11, ts_ns=17, success=True),
    ]
