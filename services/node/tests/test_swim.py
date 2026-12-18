import asyncio
import random

import pytest

from app.services.membership.membership_table import MembershipTable, Status
from app.services.membership.detector import FailureDetector
from app.services.membership.gossip import GossipService
from app.transport import TransportError

NODES = {"n1": "n1:8080", "n2": "n2:8080", "n3": "n3:8080", "n4": "n4:8080"}


class Clock:
    def __init__(self): self.t = 1_000_000_000
    def __call__(self): return self.t
    def advance(self, s): self.t += int(s * 1e9)


class FakeTransport:
    def __init__(self): self.down = set(); self.sent = []
    async def post(self, addr, path, payload, *, timeout_s=None):
        self.sent.append((addr, path, payload))
        if path == "/internal/ping-req":
            return {"ack": payload["target_addr"] not in self.down}
        if addr in self.down:
            raise TransportError(addr, path, "down")
        if path == "/internal/gossip":
            return {"table": [], "is_in_active": True, "continuously_live": True}
        return {"sender": addr, "incarnation": 1, "status": "alive"}


class FakeGossip:
    def __init__(self): self.pushed = 0
    async def push_self(self): self.pushed += 1


def make(pause_gap_s: float = 1000.0):
    clk = Clock()
    table = MembershipTable(self_id="n1", nodes=NODES, clock_ns=clk,
                            wall_ms=lambda: 1, t_start_s=13, pause_gap_s=pause_gap_s)
    table.init_from_config()
    tr = FakeTransport(); gos = FakeGossip()
    det = FailureDetector(table, tr, gos, self_id="n1", nodes=NODES,
                          clock_ns=clk, watch_interval_s=0.01)
    table.on_self_suspect = det.refute
    table.on_pause = det.reset_after_pause
    return table, tr, gos, det, clk


def test_effective_count_hold_param():
    table, *_, clk = make()
    assert table.effective_count() == 4
    table.mark_dead("n2")
    assert table.effective_count(hold_ns=0) == 3
    assert table.effective_count(hold_ns=int(13e9)) == 4
    clk.advance(14)
    assert table.effective_count(hold_ns=int(13e9)) == 3


def test_dead_since_not_shifted():
    table, *_, clk = make()
    table.mark_dead("n2")
    first = {e.node_id: e.dead_since_ns for e in table.read_membership()}["n2"]
    clk.advance(5)
    table.mark_dead("n2")
    assert {e.node_id: e.dead_since_ns for e in table.read_membership()}["n2"] == first


def test_suspect_not_downgrade_dead():
    table, *_ = make()
    table.mark_dead("n2")
    table.mark_suspect("n2")
    assert table.status_of("n2") == Status.DEAD


def test_no_ack_suspect_then_dead(monkeypatch):
    table, tr, gos, det, clk = make()
    tr.down = set(NODES.values())
    monkeypatch.setattr(random, "choice", lambda seq: "n2")
    asyncio.run(det._round())
    assert table.status_of("n2") == Status.SUSPECT
    clk.advance(4)
    det.watch_once()
    assert table.status_of("n2") == Status.DEAD


def test_indirect_ack_keeps_alive(monkeypatch):
    table, tr, gos, det, clk = make()
    monkeypatch.setattr(random, "choice", lambda seq: "n2")
    async def no_direct(addr): return False
    async def yes_indirect(n, t): return True
    monkeypatch.setattr(det, "_ping", no_direct)
    monkeypatch.setattr(det, "_ping_req", yes_indirect)
    asyncio.run(det._round())
    assert table.status_of("n2") == Status.ALIVE


def test_refute_bumps_and_pushes():
    table, tr, gos, det, clk = make()
    before = table.self_incarnation()
    async def run():
        table.merge([{"node_id": "n1", "addr": "n1:8080", "status": "suspect",
                      "incarnation": before, "ready": True}])
        await asyncio.sleep(0)
    asyncio.run(run())
    assert table.self_incarnation() == before + 1
    assert table.status_of("n1") == Status.ALIVE
    assert gos.pushed == 1


def test_pause_reset_clears_deadlines():
    table, tr, gos, det, clk = make()
    det._suspect("n2")
    assert "n2" in det._suspect_deadline
    det.reset_after_pause()
    assert det._suspect_deadline == {}
    clk.advance(5)
    det.watch_once()
    assert table.status_of("n2") == Status.SUSPECT


def test_push_self_sends_full_snapshot():
    clk = Clock()
    table = MembershipTable(self_id="n1", nodes=NODES, clock_ns=clk,
                            wall_ms=lambda: 1, t_start_s=13, pause_gap_s=1)
    table.init_from_config()
    tr = FakeTransport()
    gos = GossipService(table, tr, self_id="n1", nodes=NODES,
                        distributor_addr="dist:8080")
    asyncio.run(gos.push_self())
    tables = [p["table"] for a, path, p in tr.sent if path == "/internal/gossip"]
    assert tables and all(len(t) == len(NODES) for t in tables)
    assert all(any(e["node_id"] == "n1" for e in t) for t in tables)


def test_old_deadline_not_kill_new_incarnation():
    table, tr, gos, det, clk = make()
    det._suspect("n2")
    clk.advance(2)
    table.merge([{"node_id": "n2", "addr": "n2:8080", "status": "suspect",
                  "incarnation": 1, "ready": False}])
    clk.advance(1)
    det.watch_once()
    assert table.status_of("n2") == Status.SUSPECT
    clk.advance(3)
    det.watch_once()
    assert table.status_of("n2") == Status.DEAD


def test_repeated_suspect_keeps_first_deadline():
    table, tr, gos, det, clk = make()
    det._suspect("n2")
    clk.advance(1); det._suspect("n2")
    clk.advance(1); det._suspect("n2")
    clk.advance(1)
    det.watch_once()
    assert table.status_of("n2") == Status.DEAD


def test_late_ping_does_not_suspect_new_incarnation(monkeypatch):
    table, tr, gos, det, clk = make()
    monkeypatch.setattr(random, "choice", lambda seq: "n2")
    async def slow_ping(addr):
        table.merge([{"node_id": "n2", "addr": "n2:8080", "status": "alive",
                      "incarnation": 5, "ready": True}])
        return False
    async def no_indirect(n, t): return False
    monkeypatch.setattr(det, "_ping", slow_ping)
    monkeypatch.setattr(det, "_ping_req", no_indirect)
    asyncio.run(det._round())
    assert table.status_of("n2") == Status.ALIVE


def test_gossip_targets_suspect_when_alive_empty():
    nodes2 = {"n1": "n1:8080", "n2": "n2:8080"}
    clk = Clock()
    table = MembershipTable(self_id="n1", nodes=nodes2, clock_ns=clk,
                            wall_ms=lambda: 1, t_start_s=13, pause_gap_s=1)
    table.init_from_config()
    table.mark_suspect("n2")
    gos = GossipService(table, FakeTransport(), self_id="n1", nodes=nodes2)
    assert gos._pick_targets() == ["n2"]


def test_on_pause_only_on_real_gap():
    table, tr, gos, det, clk = make(pause_gap_s=1)
    calls = []
    table.on_pause = lambda: calls.append(1)
    table.sweep()
    assert calls == []
    clk.advance(5)
    table.sweep()
    assert calls == [1]

def test_pause_before_deadline_processing():
    table, tr, gos, det, clk = make(pause_gap_s=1)
    det._suspect("n2")
    clk.advance(4)
    det.watch_once()
    assert table.status_of("n2") == Status.SUSPECT

class ReplyTransport(FakeTransport):
    def __init__(self, reply):
        super().__init__()
        self.reply = reply
    async def post(self, addr, path, payload, *, timeout_s=None):
        self.sent.append((addr, path, payload))
        if path == "/internal/gossip":
            return self.reply
        return await super().post(addr, path, payload, timeout_s=timeout_s)


def make_gossip(table, tr):
    return GossipService(table, tr, self_id="n1", nodes=NODES, distributor_addr=None)


def test_reprobe_round_robin_and_none():
    table, tr, gos, det, clk = make()
    g = make_gossip(table, FakeTransport())
    assert g._pick_reprobe_target() is None
    table.mark_dead("n2"); table.mark_dead("n3")
    seq = [g._pick_reprobe_target() for _ in range(4)]
    assert seq == ["n2", "n3", "n2", "n3"]


def test_failed_reprobe_keeps_dead_and_quota():
    table, tr, gos, det, clk = make()
    tr.down = {"n2:8080"}
    g = make_gossip(table, tr)
    table.mark_dead("n2")
    before = table.effective_count()
    asyncio.run(g._reprobe_round())
    assert table.status_of("n2") == Status.DEAD      # не Suspect
    assert table.effective_count() == before         # квота не тронута


def test_http_success_alone_does_not_make_alive():
    table, tr, gos, det, clk = make()
    inc = table.incarnation_of("n2")
    reply = {"table": [{"node_id": "n2", "addr": "n2:8080",
                        "status": "alive", "incarnation": inc, "ready": True}]}
    g = make_gossip(table, ReplyTransport(reply))
    table.mark_dead("n2")
    asyncio.run(g._reprobe_round())
    assert table.status_of("n2") == Status.DEAD


def test_reprobe_merge_higher_incarnation_revives():
    table, tr, gos, det, clk = make()
    reply = {"table": [{"node_id": "n2", "addr": "n2:8080",
                        "status": "alive", "incarnation": 99, "ready": True}]}
    g = make_gossip(table, ReplyTransport(reply))
    table.mark_dead("n2")
    asyncio.run(g._reprobe_round())
    assert table.status_of("n2") == Status.ALIVE


def test_accept_gossip_from_locally_dead_sender():
    table, tr, gos, det, clk = make()
    g = make_gossip(table, FakeTransport())
    table.mark_dead("n2")
    res = asyncio.run(g.on_gossip({"sender": "n2", "table": []}))
    assert any(e["node_id"] == "n1" for e in res["table"])


class TickingClock:
    def __init__(self, start=1_000_000_000): self.t = start
    def __call__(self):
        self.t += 1
        return self.t


def test_make_version_strictly_increasing():
    table, tr, gos, det, clk = make()
    g = GossipService(table, FakeTransport(), self_id="n1", nodes=NODES,
                      distributor_addr="dist:8080", generation=7,
                      clock_ns=TickingClock())
    v1, v2 = g.make_version(), g.make_version()
    assert v1["generation"] == v2["generation"] == 7
    assert v2["issued_at_ns"] > v1["issued_at_ns"]


def test_version_only_to_distributor():
    table, tr, gos, det, clk = make()
    tr = FakeTransport()
    g = GossipService(table, tr, self_id="n1", nodes=NODES,
                      distributor_addr="dist:8080", generation=3,
                      clock_ns=TickingClock())
    asyncio.run(g._send_to_distributor(g._snapshot()))
    asyncio.run(g._send_to_node("n2", g._snapshot()))
    dist = [p for a, path, p in tr.sent if a == "dist:8080"][0]
    node = [p for a, path, p in tr.sent if a == "n2:8080"][0]
    assert dist["version"]["generation"] == 3
    assert isinstance(dist["version"]["issued_at_ns"], int)
    assert "version" not in node