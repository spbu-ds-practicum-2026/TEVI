import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from app import main
from app.main import app
from app.models.gossip import GossipRequest, GossipVersion
from app.services.upstream_client import UpstreamClient


@pytest.fixture
def open_client(monkeypatch, tmp_path):
    config_path = tmp_path / "cluster.json"
    config_path.write_text(
        '{"n0":2,"nodes":{"n1":"http://node1","n2":"http://node2"},"T":0.5,"T_grace":0.25,"T_view":1.5,"t_req":2,"R_max":2}',
        encoding="utf-8",
    )
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.setattr(app, "state", type(app.state)())

    @asynccontextmanager
    async def client():
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://distributor"
            ) as http_client:
                yield http_client

    return client


@pytest.fixture
def clock(monkeypatch):
    monotonic = Mock(return_value=10.25)
    monkeypatch.setattr(main, "monotonic", monotonic)
    return monotonic


def gossip_message(sender="n1", node_ids=("n1", "n2"), incarnation=0, *, generation=1, issued=0):
    return {
        "sender": sender,
        "version": {"generation": generation, "issued_at_ns": issued},
        "table": [
            {
                "node_id": node_id,
                "addr": f"{node_id}:8080",
                "status": "alive",
                "incarnation": incarnation,
            }
            for node_id in node_ids
        ],
    }


def test_valid_gossip_returns_empty_table_and_stores_table(open_client, clock):
    message = gossip_message()

    async def check():
        async with open_client() as client:
            response = await client.post("/internal/gossip", json=message)
            assert response.status_code == 200
            assert response.json() == {
                "table": [],
            }
            assert app.state.node_registry.latest("n1") == (
                GossipRequest.model_validate(message).table, 10.25
            )
            assert app.state.node_registry.latest("n2") is None

    asyncio.run(check())
    assert clock.call_count == 2


@pytest.mark.parametrize(
    "message",
    [
        {k: v for k, v in gossip_message().items() if k != "sender"},
        {k: v for k, v in gossip_message().items() if k != "version"},
        gossip_message(issued=True),
        gossip_message(generation=-1),
        {**gossip_message(), "sender": 1},
        gossip_message(node_ids=("n1", "n1")),
        gossip_message(node_ids=("n2",)),
    ],
    ids=["missing-sender", "missing-version", "boolean-time", "negative-generation", "wrong-type", "duplicate-node", "missing-sender-entry"],
)
def test_structural_gossip_errors_return_422(open_client, clock, message):
    async def check():
        async with open_client() as client:
            response = await client.post("/internal/gossip", json=message)
            assert response.status_code == 422
            assert app.state.node_registry.all_fresh(now=10.25, t_view=2.0) == {}

    asyncio.run(check())
    clock.assert_not_called()


def test_malformed_gossip_json_returns_422(open_client, clock):
    async def check():
        async with open_client() as client:
            response = await client.post(
                "/internal/gossip", content=b"{", headers={"Content-Type": "application/json"}
            )
            assert response.status_code == 422
            assert app.state.node_registry.all_fresh(now=10.25, t_view=2.0) == {}

    asyncio.run(check())
    clock.assert_not_called()


@pytest.mark.parametrize(
    ("message", "expected_detail"),
    [
        (gossip_message(node_ids=("n1",)), "missing=['n2'], unknown=[]"),
        (gossip_message(node_ids=("n1", "n2", "n9")), "missing=[], unknown=['n9']"),
        (gossip_message("n9", ("n1", "n2", "n9")), "missing=[], unknown=['n9']"),
    ],
    ids=["missing-node", "unknown-node", "unknown-sender"],
)
def test_contextual_gossip_errors_return_400(open_client, clock, message, expected_detail):
    async def check():
        async with open_client() as client:
            response = await client.post("/internal/gossip", json=message)
            assert response.status_code == 400
            assert response.json() == {
                "detail": (
                    f"Gossip table from sender {message['sender']!r} "
                    f"does not match cluster membership ({expected_detail})"
                )
            }
            assert app.state.node_registry.all_fresh(now=10.25, t_view=2.0) == {}

    asyncio.run(check())
    clock.assert_not_called()


def test_rejected_gossip_preserves_table_until_next_valid_request(open_client, clock):
    first = gossip_message(incarnation=1)
    second = gossip_message(incarnation=2, issued=1)

    async def check():
        async with open_client() as client:
            registry = app.state.node_registry
            response = await client.post("/internal/gossip", json=first)
            assert response.status_code == 200
            original = (GossipRequest.model_validate(first).table, 10.25)
            assert registry.latest("n1") == original

            clock.return_value = 12.5
            response = await client.post("/internal/gossip", json=gossip_message(node_ids=("n1",)))
            assert response.status_code == 400
            assert registry.latest("n1") == original

            response = await client.post("/internal/gossip", json={"sender": "n1"})
            assert response.status_code == 422
            assert registry.latest("n1") == original

            response = await client.post("/internal/gossip", json=second)
            assert response.status_code == 200
            assert registry.latest("n1") == (GossipRequest.model_validate(second).table, 12.5)

    asyncio.run(check())
    assert clock.call_count == 5


def test_gossip_from_two_senders_is_stored_independently(open_client, clock):
    first = gossip_message("n1", incarnation=1)
    second = gossip_message("n2", incarnation=2)

    async def check():
        async with open_client() as client:
            assert (await client.post("/internal/gossip", json=first)).status_code == 200
            clock.return_value = 12.5
            assert (await client.post("/internal/gossip", json=second)).status_code == 200
            registry = app.state.node_registry
            assert registry.latest("n1") == (GossipRequest.model_validate(first).table, 10.25)
            assert registry.latest("n2") == (GossipRequest.model_validate(second).table, 12.5)

    asyncio.run(check())


def test_health_and_check_work_before_first_gossip(open_client, monkeypatch, clock):
    upstream_check = AsyncMock(
        return_value=httpx.Response(200, content=b"ok", headers={"Content-Type": "text/plain"})
    )
    monkeypatch.setattr(UpstreamClient, "check", upstream_check)

    async def check():
        async with open_client() as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json() == {"status": "ok"}

            response = await client.post(
                "/v1/check", headers={"X-User-Id": "demo-user"}, content=b"payload"
            )
            assert response.status_code == 503
            upstream_check.assert_not_awaited()
            assert (await client.post("/internal/gossip", json=gossip_message())).status_code == 200
            headers = {"X-User-Id": "demo-user"}
            assert (await client.post("/v1/check", headers=headers)).status_code == 503
            upstream_check.assert_not_awaited()
            clock.return_value = 11.0
            response = await client.post("/v1/check", headers=headers, content=b"payload")
            assert response.status_code == 200
            assert response.content == b"ok"

    asyncio.run(check())
    upstream_check.assert_awaited_once_with(
        node_addr="http://node1", user_id="demo-user", request_id="3", body=b"payload",
        version=GossipVersion(generation=1, issued_at_ns=0), content_type=None,
    )


def test_expiration_retry_and_json_events(open_client, clock, monkeypatch, capsys):
    async def forward(**kwargs):
        if kwargs["node_addr"] == "http://node1":
            clock.return_value = 11.75
            return httpx.Response(503)
        return httpx.Response(200)

    upstream = AsyncMock(side_effect=forward)
    monkeypatch.setattr(UpstreamClient, "check", upstream)

    async def check():
        async with open_client() as client:
            arbiter = app.state.arbiter
            assert app.state.gossip_receiver._arbiter is app.state.client_handler._arbiter is arbiter
            for sender, now in (("n1", 10.25), ("n1", 10.25), ("n2", 11.0)):
                clock.return_value = now
                message = gossip_message(sender)
                for entry in message["table"]:
                    entry["ready"] = False
                assert (await client.post("/internal/gossip", json=message)).status_code == 200

            headers = {"X-User-Id": "u", "X-Request-Id": "r"}
            assert (await client.post("/v1/check", headers=headers)).status_code == 200
            clock.return_value = 12.5
            assert (await client.post("/v1/check", headers=headers)).status_code == 503
            assert upstream.await_count == 2

    asyncio.run(check())
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    times = [event.pop("ts_ns") for event in events]
    assert all(type(ts) is int and ts > 0 for ts in times)
    assert times == sorted(times)
    assert all(event.pop("source") == "distributor" for event in events)
    ids = {"user_id": "u", "request_id": "r"}
    assert events == [
        {"event": "init", "nodes": ["n1", "n2"], "active_group": [], "routable_ids": []},
        {"event": "quarantine_started", "node_id": "n1", "deadline_ns": 11_000_000_000},
        {"event": "active_group_changed", "active_group": ["n1"]},
        {"event": "quarantine_ended", "node_id": "n1", "reason": "expired"},
        {"event": "routing_changed", "routable_ids": ["n1"]},
        {"event": "quarantine_started", "node_id": "n2", "deadline_ns": 11_750_000_000},
        {"event": "active_group_changed", "active_group": ["n1", "n2"]},
        {"event": "forward_attempt", **ids, "node_id": "n1", "attempt": 1},
        {"event": "quarantine_ended", "node_id": "n2", "reason": "expired"},
        {"event": "active_group_changed", "active_group": ["n2"]},
        {"event": "routing_changed", "routable_ids": ["n2"]},
        {"event": "forward_attempt", **ids, "node_id": "n2", "attempt": 2},
        {"event": "active_group_changed", "active_group": []},
        {"event": "routing_changed", "routable_ids": []},
    ]


def test_expired_sender_leaves_before_rejoining(open_client, clock, capsys):
    async def check():
        async with open_client() as client:
            message = gossip_message()
            assert (await client.post("/internal/gossip", json=message)).status_code == 200
            capsys.readouterr()
            clock.return_value = 11.75
            for invalid, status in ((gossip_message(node_ids=("n1",)), 400), ({}, 422)):
                assert (await client.post("/internal/gossip", json=invalid)).status_code == status
                assert capsys.readouterr().out == ""
            message["version"]["issued_at_ns"] = 1
            assert (await client.post("/internal/gossip", json=message)).status_code == 200
            assert app.state.arbiter.get_routable_ids() == []
            clock.return_value = 12.499999
            assert app.state.arbiter.get_routable_ids() == []
            clock.return_value = 12.5
            assert app.state.arbiter.get_routable_ids() == ["n1"]

    asyncio.run(check())
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [row["routable_ids"] for row in events if row["event"] == "routing_changed"] == [
        ["n1"], [], ["n1"]
    ]


@pytest.mark.parametrize("mime", [None, "application/json; charset=utf-8", "multipart/form-data; boundary=XyZ"])
def test_proxy_keeps_mime_and_bytes_on_retry(open_client, clock, monkeypatch, mime):
    sent = []
    body = b"\x00\xff original\r\n"

    real_client = httpx.AsyncClient

    async def check():
        async def respond(request):
            sent.append(request)
            if len(sent) == 1:
                # A new report arrives while the first upstream request is in flight.
                await send_report("n2", 7, 42)
                return httpx.Response(503)
            return httpx.Response(200)

        async def send_report(node, generation, issued):
            message = gossip_message(node, generation=generation, issued=issued)
            response = await client.post("/internal/gossip", json=message)
            assert response.status_code == 200
            assert response.json() == {"table": []}

        monkeypatch.setattr(
            httpx, "AsyncClient",
            lambda **kw: real_client(**kw) if kw else real_client(transport=httpx.MockTransport(respond)),
        )
        async with open_client() as client:
            await send_report("n1", 2, 123456789000)
            await send_report("n2", 6, 1000)
            clock.return_value = 11.0
            headers = {
                "X-User-Id": "user", "X-Request-Id": "req",
                "X-Node-Generation": "999", "X-Node-Issued-At-Ns": "999",
            }
            if mime is not None:
                headers["Content-Type"] = mime
            for issued in (None, 123456789001, 123456789000):
                if issued is not None:
                    await send_report("n1", 2, issued)
                assert (await client.post("/v1/check", headers=headers, content=body)).status_code == 200
                if issued == 123456789001:
                    assert (await client.post("/v1/check", headers=headers, content=body)).status_code == 200

    asyncio.run(check())
    assert [
        (r.url.host, r.headers["X-Node-Generation"], r.headers["X-Node-Issued-At-Ns"])
        for r in sent
    ] == [
        ("node1", "2", "123456789000"), ("node2", "7", "42"),
        ("node1", "2", "123456789001"), ("node2", "7", "42"),
        ("node1", "2", "123456789001"),
    ]
    for request in sent:
        assert request.headers.get("Content-Type") == mime
        assert request.headers["X-User-Id"] == "user"
        assert request.headers["X-Request-Id"] == "req"
        assert request.content == body


def test_http_partition_continuity_and_no_forward_outside_group(
    open_client, clock, monkeypatch, capsys
):
    upstream = AsyncMock(return_value=httpx.Response(200))
    monkeypatch.setattr(UpstreamClient, "check", upstream)

    async def check():
        async with open_client() as client:
            async def send(message):
                response = await client.post("/internal/gossip", json=message)
                assert response.status_code == 200
                assert response.json() == {
                    "table": [],
                }

            async def request():
                return (await client.post("/v1/check", headers={"X-User-Id": "u"})).status_code

            await send(gossip_message("n1"))
            await send(gossip_message("n2"))
            clock.return_value = 11
            assert await request() == 200
            split = gossip_message("n2", issued=1)
            split["table"][0]["status"] = "suspect"
            await send(split)
            assert app.state.arbiter._graph == {"n1": set(), "n2": set()}
            assert app.state.arbiter.get_active_group() == ["n1"]
            assert await request() == 200
            await send(split)
            clock.return_value = 11.75
            assert await request() == 503
            assert app.state.arbiter._graph == {"n2": set()}
            await send(gossip_message("n1", issued=1))
            assert await request() == 503
            await send(gossip_message("n2", issued=2))
            assert app.state.arbiter.get_active_group() == ["n1", "n2"]
            clock.return_value = 12.5
            assert await request() == 200

    asyncio.run(check())
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [e["active_group"] for e in events if e["event"] == "active_group_changed"] == [
        ["n1"], ["n1", "n2"], ["n1"], [], ["n1"], ["n1", "n2"],
    ]
    assert [e["routable_ids"] for e in events if e["event"] == "routing_changed"] == [
        ["n1", "n2"], ["n1"], [], ["n1", "n2"],
    ]
    assert [e["request_id"] for e in events if e["event"] == "forward_attempt"] == ["1", "2", "5"]
    assert [c.kwargs["node_addr"] for c in upstream.await_args_list] == ["http://node1"] * 3


def test_replayed_gossip_does_not_change_graph_or_extend_freshness(open_client, clock, capsys):
    async def check():
        async with open_client() as client:
            arbiter = app.state.arbiter
            registry = app.state.node_registry
            assert app.state.client_handler._registry is app.state.gossip_receiver._registry is registry
            assert arbiter._registry is registry

            async def submit(message):
                response = await client.post("/internal/gossip", json=message)
                assert response.status_code == 200
                assert response.json() == {"table": []}

            original = gossip_message(issued=10**18)
            await submit(original)
            clock.return_value = 10.75
            await submit(gossip_message(issued=10**18 + 1))
            clock.return_value = 11
            assert arbiter.get_routable_ids() == ["n1"]
            capsys.readouterr()
            rejected = gossip_message(issued=10**18 + 1)
            rejected["table"][0]["status"] = "dead"
            clock.return_value = 12.24
            await submit(rejected)
            await submit(original)
            assert registry.latest("n1")[1] == 10.75
            assert arbiter._graph == {"n1": set()}
            assert arbiter.get_active_group() == arbiter.get_routable_ids() == ["n1"]
            assert capsys.readouterr().out == ""
            clock.return_value = 12.25
            await submit(original)
            assert arbiter._graph == {}
            assert arbiter.get_routable_ids() == []
            assert registry.get_version("n1").issued_at_ns == 10**18 + 1
            await submit(gossip_message(generation=2, issued=0))
            assert arbiter.get_active_group() == ["n1"]
            assert arbiter.get_routable_ids() == []
            clock.return_value = 13
            assert arbiter.get_routable_ids() == ["n1"]

    asyncio.run(check())
