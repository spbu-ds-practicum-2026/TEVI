import asyncio
import json
import logging
from unittest.mock import AsyncMock

import httpx

from app.config import NodeConfig
from app.handler import NodeHandler
from app.main import build_limiter
from app.services.membership.membership_table import MembershipTable
from app.transport import Transport, TransportError
import pytest


CHECK = "/internal/check"
TARGET = "target:8080"
HEADERS = {
    "X-User-Id": "42",
    "X-Request-Id": "r1",
    "Content-Type": "application/octet-stream",
}
BODY = b"\x00\xffdemo"

def vheaders(now_ns, generation=1, **extra):
    return {**HEADERS, "X-Node-Generation": str(generation),
            "X-Node-Issued-At-Ns": str(now_ns), **extra}


def test_version_rejections_and_quota():
    async def scenario():
        nodes = {"n1": "node1:8080"}
        config = NodeConfig(self_id="n1", nodes=nodes, target_addr=TARGET,
                            distributor_addr=None, L=1, T_s=10, T_grace_s=3, t_handle_s=0.5)
        table = MembershipTable(self_id="n1", nodes=nodes, clock_ns=lambda: 0, protect_s=0)
        table.init_from_config()
        limiter, store, observer = build_limiter(config, table, generation=5)
        limiter.clock_ns = lambda: config.tau_ns + 1
        transport = Transport()
        transport.post_raw = AsyncMock(return_value=(200, b"ok", "text/plain"))
        h = NodeHandler(table, limiter, transport, observer=observer, self_id="n1", target_addr=TARGET)
        base = {"x-user-id": "42"}

        async def code(hdrs):
            res = await h.handle(BODY, hdrs)
            return res[0]

        now = limiter.clock_ns()
        ok = {**base, "x-node-generation": "5", "x-node-issued-at-ns": str(now)}
        assert await code(base) == 503
        for key in ("x-node-generation", "x-node-issued-at-ns"):
            assert await code({k: v for k, v in ok.items() if k != key}) == 503
            for bad in ("", "-1", "+1", "1.5", " 1", "1_0", "abc", "١"):
                assert await code({**ok, key: bad}) == 503
        assert await code({**ok, "x-node-generation": "4"}) == 503
        for issued in (0, 1, now + 1):
            assert await code({**ok, "x-node-issued-at-ns": str(issued)}) == 503
        transport.post_raw.assert_not_awaited()
        assert not store.windows
        assert await code(ok) == 200
        assert await code(ok) == 429
    asyncio.run(scenario())

def test_internal_check_quarantine_admission_and_quota(caplog):
    async def scenario():
        nodes = {"n1": "node1:8080", "n2": "node2:8080"}
        config = NodeConfig(
            self_id="n1", nodes=nodes, target_addr=TARGET, distributor_addr=None,
            L=2, T_s=10, T_grace_s=3, t_handle_s=0.5,
        )
        now = [0]
        table = MembershipTable(
            self_id=config.self_id, nodes=config.nodes, clock_ns=lambda: now[0],
            protect_s=config.T_s, pause_gap_s=20,
        )
        table.init_from_config()
        limiter, store, observer = build_limiter(config, table, generation=1)
        limiter.clock_ns = lambda: now[0]
        transport = Transport()
        transport.post_raw = AsyncMock(return_value=(200, b"\x00ok", "application/octet-stream"))
        handler = NodeHandler(
            table, limiter, transport, observer=observer, self_id=config.self_id, target_addr=config.target_addr,
        )
        transport.register(CHECK, handler.handle)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=transport._app), base_url="http://node",
        ) as client:
            missing_user = await client.post(CHECK, content=BODY)
            assert missing_user.status_code == 400
            in_quarantine = await client.post(CHECK, content=BODY, headers=vheaders(0))
            assert in_quarantine.status_code == 503
            transport.post_raw.assert_not_awaited()

            now[0] = config.hold_ns
            accepted = await client.post(CHECK, content=BODY, headers=vheaders(now[0]))
            assert accepted.status_code == 200
            assert accepted.content == b"\x00ok"
            assert accepted.headers["content-type"] == "application/octet-stream"

            denied = await client.post(CHECK, content=BODY,
                                       headers=vheaders(now[0], **{"X-Request-Id": "r2"}))
            assert denied.status_code == 429
            transport.post_raw.assert_awaited_once_with(
                TARGET, "/handle", BODY, timeout_s=0.5,
                headers={"X-Request-Id": "r1", "Content-Type": "application/octet-stream"},
            )
        return now[0]

    with caplog.at_level(logging.INFO, logger="events"):
        decision_time = asyncio.run(scenario())

    entries = [json.loads(r.getMessage()) for r in caplog.records if r.name == "events"]
    assert entries == [
        {"event": "admission", "source": "n1", "ts_ns": decision_time,
         "user_id": "42", "request_id": "r1", "n": 2, "q": 1},
    ]


def test_target_error_returns_502_and_admission_still_spends_quota():
    async def scenario():
        nodes = {"n1": "node1:8080"}
        config = NodeConfig(
            self_id="n1", nodes=nodes, target_addr=TARGET, distributor_addr=None,
            L=1, T_s=10, T_grace_s=3, t_handle_s=0.5,
        )
        table = MembershipTable(self_id="n1", nodes=nodes, clock_ns=lambda: 0, t_start_s=0)
        table.init_from_config()
        limiter, store, observer = build_limiter(config, table, generation=1)
        limiter.clock_ns = lambda: 0
        transport = Transport()
        transport.post_raw = AsyncMock(side_effect=TransportError(TARGET, "/handle", "offline"))
        handler = NodeHandler(table, limiter, transport, observer=observer, self_id="n1", target_addr=TARGET)

        vh = {"x-user-id": "42", "x-node-generation": "1", "x-node-issued-at-ns": "0"}
        status, _ = await handler.handle(BODY, vh)
        assert status == 502
        status, _ = await handler.handle(BODY, vh)
        assert status == 429
        assert transport.post_raw.await_count == 1

    asyncio.run(scenario())


def test_init_event(caplog):
    from app.main import _log_init
    nodes = {"n1": "node1:8080"}
    config = NodeConfig(self_id="n1", nodes=nodes, target_addr=TARGET,
                        distributor_addr=None, L=100, T_s=10, T_grace_s=3, t_handle_s=0.5)
    table = MembershipTable(self_id="n1", nodes=nodes, clock_ns=lambda: 0, protect_s=10)
    table.init_from_config()
    limiter, _, _ = build_limiter(config, table, generation=3)
    with caplog.at_level(logging.INFO, logger="events"):
        _log_init(config, table, 3, limiter)
    ev = [json.loads(r.getMessage()) for r in caplog.records if r.name == "events"]
    assert len(ev) == 1 and ev[0]["event"] == "init"
    assert ev[0]["generation"] == 3 and ev[0]["started_at_ns"] == 0
    assert ev[0]["table"] == [{"node_id": "n1", "status": "alive",
                               "incarnation": table.self_incarnation()}]


def quota_setup(monkeypatch, count):
    now = [0]
    monkeypatch.setattr("app.main.clock_ns", lambda: now[0])
    nodes = {f"n{i}": f"node{i}:8080" for i in range(1, count + 1)}
    cfg = NodeConfig(self_id="n1", nodes=nodes, target_addr=TARGET, distributor_addr=None,
                     L=count, T_s=5, T_grace_s=8, t_handle_s=0.5)
    table = MembershipTable(self_id="n1", nodes=nodes, clock_ns=lambda: now[0])
    table.init_from_config()
    limiter, _, observer = build_limiter(cfg, table, generation=1)
    return cfg, table, limiter, observer, now


def quota_events(caplog):
    events = [json.loads(r.getMessage()) for r in caplog.records if r.name == "events"]
    return [e for e in events if e["event"] in ("quota_changed", "admission")]


def test_sweep_and_membership_observe_same_quota(monkeypatch, caplog):
    from app.main import _ticker

    cfg, table, limiter, observer, now = quota_setup(monkeypatch, 2)
    table.mark_dead("n2")
    now[0] = cfg.hold_ns
    observer.observe(now[0])
    assert quota_events(caplog) == []

    async def one_tick(delay):
        assert delay == cfg.sweep_interval_s
        raise asyncio.CancelledError

    monkeypatch.setattr(asyncio, "sleep", one_tick)
    now[0] += 1
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(_ticker(table, observer, cfg.sweep_interval_s))
    assert limiter.quota_calculator.quota_ns(now[0]) == (1, 2)
    assert len(quota_events(caplog)) == 1
    observer.observe(now[0])
    now[0] += 1
    table.merge([{"node_id": "n2", "status": "alive", "incarnation": 1}])
    assert len(quota_events(caplog)) == 2
    observer.observe(now[0])
    assert quota_events(caplog) == [
        {"event": "quota_changed", "source": "n1", "ts_ns": cfg.hold_ns + 1, "n": 1, "q": 2},
        {"event": "quota_changed", "source": "n1", "ts_ns": cfg.hold_ns + 2, "n": 2, "q": 1},
    ]


@pytest.mark.parametrize("count, expected", [(2, 200), (4, 429)])
def test_request_observes_hold_expiry_before_admission_or_denial(monkeypatch, caplog, count, expected):
    cfg, table, limiter, observer, now = quota_setup(monkeypatch, count)
    transport = AsyncMock(spec=Transport)
    transport.post_raw.return_value = (200, b"ok", "text/plain")
    handler = NodeHandler(table, limiter, transport, observer=observer, self_id="n1", target_addr=TARGET)

    def send():
        headers = {k.lower(): v for k, v in vheaders(now[0]).items()}
        return asyncio.run(handler.handle(BODY, headers))[0]

    table.mark_dead("n2")
    now[0] = cfg.hold_ns
    assert send() == 200
    caplog.clear()
    now[0] += 1
    assert send() == expected
    events = quota_events(caplog)
    assert events[0] == {"event": "quota_changed", "source": "n1", "ts_ns": now[0],
                         "n": count - 1, "q": count // (count - 1)}
    if expected == 200:
        assert len(events) == 2 and events[1]["event"] == "admission"
        assert events[1]["ts_ns"] == events[0]["ts_ns"]
        assert (events[1]["n"], events[1]["q"]) == (1, 2)
    else:
        assert len(events) == 1
        assert transport.post_raw.await_count == 1
