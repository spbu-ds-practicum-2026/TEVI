import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from app import main
from app.clients import gossip_receiver
from app.main import app
from app.models.gossip import GossipRequest
from app.services.upstream_client import UpstreamClient


@pytest.fixture
def open_client(monkeypatch, tmp_path, routing_clock):
    config_path = tmp_path / "cluster.json"
    config_path.write_text(
        '{"n0":2,"nodes":{"n2":"http://node2","n1":"http://node1"},"t_req":2,"R_max":1,"T":10,"T_grace":3,"g":0.5,"T_view":1.5,"arbiter_period":0.75}',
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
    monkeypatch.setattr(gossip_receiver, "time", SimpleNamespace(monotonic=monotonic))
    return monotonic


def gossip_message(sender="n1", node_ids=("n1", "n2"), incarnation=0):
    return {
        "sender": sender,
        "table": [
            {
                "node_id": node_id,
                "addr": f"{node_id}:8080",
                "status": "alive",
                "incarnation": incarnation,
                "ready": True,
            }
            for node_id in node_ids
        ],
    }


def test_valid_gossip_returns_flags_and_stores_table(open_client, clock):
    message = gossip_message()

    async def check():
        async with open_client() as client:
            response = await client.post("/internal/gossip", json=message)
            assert response.status_code == 200
            assert response.json() == {
                "table": [],
                "is_in_active": True,
                "continuously_live": True,
            }
            assert app.state.node_registry.latest("n1") == (
                GossipRequest.model_validate(message).table, 10.25
            )
            assert app.state.node_registry.latest("n2") is None

    asyncio.run(check())
    clock.assert_called_once_with()


@pytest.mark.parametrize(
    "message",
    [
        {"table": gossip_message()["table"]},
        {**gossip_message(), "sender": 1},
        gossip_message(node_ids=("n1", "n1")),
        gossip_message(node_ids=("n2",)),
    ],
    ids=["missing-field", "wrong-type", "duplicate-node", "missing-sender-entry"],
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
    second = gossip_message(incarnation=2)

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
    assert clock.call_count == 2


def test_gossip_from_two_senders_is_stored_independently(open_client, clock, monkeypatch):
    first = gossip_message("n1", incarnation=2)
    second = gossip_message("n2", incarnation=1)
    second["table"][1].update(incarnation=3, status="dead", ready=False)
    clock.side_effect = [10.25, 12.5]

    async def check():
        async with open_client() as client:
            registry = app.state.node_registry
            latest = Mock(wraps=registry.latest)
            all_fresh = Mock(wraps=registry.all_fresh)
            with monkeypatch.context() as patch:
                patch.setattr(registry, "latest", latest)
                patch.setattr(registry, "all_fresh", all_fresh)
                assert (await client.post("/internal/gossip", json=first)).status_code == 200
                assert (await client.post("/internal/gossip", json=second)).status_code == 200
            latest.assert_not_called()
            all_fresh.assert_not_called()
            assert registry.latest("n1") == (GossipRequest.model_validate(first).table, 10.25)
            assert registry.latest("n2") == (GossipRequest.model_validate(second).table, 12.5)
            aggregate = app.state.liveness_view.get_table()
            assert (aggregate["n1"].incarnation, aggregate["n1"].status) == (2, "alive")
            assert (aggregate["n2"].incarnation, aggregate["n2"].status) == (3, "dead")

    asyncio.run(check())


def test_internal_state_before_gossip(open_client):
    async def check():
        async with open_client() as client:
            response = await client.get("/internal/state")

            assert response.status_code == 200
            assert response.json() == {
                "table": {},
                "active_group": ["n1", "n2"],
                "quarantined_ids": [],
                "routable_ids": [],
            }

    asyncio.run(check())


def test_internal_state_repeated_reads_use_shared_routing_view(open_client, monkeypatch, routing_clock):
    async def check():
        async with open_client() as client:
            message = gossip_message(node_ids=("n2", "n1"), incarnation=7)
            assert (await client.post("/internal/gossip", json=message)).status_code == 200

            liveness = app.state.liveness_view
            registry = app.state.node_registry
            saved_table, received_at = registry.latest("n1")
            original_table = liveness.get_table()

            routing_clock.return_value += app.state.config.t_start
            get_snapshot = Mock(wraps=app.state.routing_view.get_snapshot)
            monkeypatch.setattr(app.state.routing_view, "get_snapshot", get_snapshot)
            get_routable_ids = Mock(wraps=app.state.routing_view.get_routable_ids)
            monkeypatch.setattr(app.state.routing_view, "get_routable_ids", get_routable_ids)
            balancer_pick = Mock(wraps=app.state.balancer.pick)
            monkeypatch.setattr(app.state.balancer, "pick", balancer_pick)
            upstream = AsyncMock(return_value=httpx.Response(200))
            monkeypatch.setattr(UpstreamClient, "check", upstream)

            expected = {
                "table": {
                    node_id: {"status": "alive", "incarnation": 7, "ready": True}
                    for node_id in ("n1", "n2")
                },
                "active_group": ["n1", "n2"],
                "quarantined_ids": [],
                "routable_ids": ["n1", "n2"],
            }
            for _ in range(2):
                response = await client.get("/internal/state")
                assert response.status_code == 200
                assert response.json() == expected

            assert liveness.get_table() == original_table
            assert registry.latest("n1") == (saved_table, received_at)
            assert registry.latest("n2") is None
            balancer_pick.assert_not_called()
            upstream.assert_not_awaited()
            assert get_snapshot.call_count == 2
            get_routable_ids.assert_not_called()

            assert (await client.post("/v1/check", headers={"X-User-Id": "demo"})).status_code == 200
            get_routable_ids.assert_called_once_with()
            balancer_pick.assert_called_once_with("demo", expected["routable_ids"])

    asyncio.run(check())


def test_health_and_check_follow_gossip_state(open_client, monkeypatch, routing_clock):
    upstream_check = AsyncMock(
        return_value=httpx.Response(200, content=b"ok", headers={"Content-Type": "text/plain"})
    )
    monkeypatch.setattr(UpstreamClient, "check", upstream_check)
    headers = {"X-User-Id": "demo-user"}

    async def check():
        async with open_client() as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json() == {"status": "ok"}

            response = await client.post("/v1/check", headers=headers, content=b"payload")
            assert response.status_code == 503
            upstream_check.assert_not_awaited()

            first = gossip_message("n1", incarnation=1)
            first["table"][1]["ready"] = False
            assert (await client.post("/internal/gossip", json=first)).status_code == 200
            assert (await client.get("/internal/state")).json() == {
                "table": {
                    "n1": {"status": "alive", "incarnation": 1, "ready": True},
                    "n2": {"status": "alive", "incarnation": 1, "ready": False},
                },
                "active_group": ["n1", "n2"],
                "quarantined_ids": ["n1", "n2"],
                "routable_ids": [],
            }
            assert (await client.post("/v1/check", headers=headers)).status_code == 503
            upstream_check.assert_not_awaited()

            routing_clock.return_value += app.state.config.t_start
            response = await client.post("/v1/check", headers=headers, content=b"payload")
            assert response.status_code == 200
            assert response.content == b"ok"
            assert response.headers["Content-Type"] == "text/plain"
            assert upstream_check.await_args.kwargs["node_addr"] == "http://node1"

            second = gossip_message("n2", incarnation=1)
            assert (await client.post("/internal/gossip", json=second)).status_code == 200
            state = (await client.get("/internal/state")).json()
            assert state["table"]["n2"]["ready"] is False
            for expected_address in ["http://node2", "http://node1"]:
                assert (await client.post("/v1/check", headers=headers)).status_code == 200
                assert upstream_check.await_args.kwargs["node_addr"] == expected_address

            second["table"][0]["status"] = "dead"
            assert (await client.post("/internal/gossip", json=second)).status_code == 200
            assert (await client.post("/v1/check", headers=headers)).status_code == 200
            assert upstream_check.await_args.kwargs["node_addr"] == "http://node2"

            second["table"][1]["status"] = "suspect"
            assert (await client.post("/internal/gossip", json=second)).status_code == 200
            assert (await client.get("/internal/state")).json() == {
                "table": {
                    "n1": {"status": "dead", "incarnation": 1, "ready": True},
                    "n2": {"status": "suspect", "incarnation": 1, "ready": True},
                },
                "active_group": ["n1", "n2"],
                "quarantined_ids": [],
                "routable_ids": [],
            }
            assert (await client.post("/v1/check", headers=headers)).status_code == 503

    asyncio.run(check())
    assert upstream_check.await_count == 4
    assert upstream_check.await_args_list[0].kwargs == {
        "node_addr": "http://node1", "user_id": "demo-user", "request_id": "3", "body": b"payload",
        "content_type": None,
    }


@pytest.mark.parametrize("quarantine_elapsed", [False, True])
def test_retry_checks_quarantine_of_new_candidate(open_client, monkeypatch, routing_clock, quarantine_elapsed):
    async def check():
        async with open_client() as client:
            first = gossip_message("n1", incarnation=1)
            first["table"][1].update(status="suspect", incarnation=0, ready=False)
            assert (await client.post("/internal/gossip", json=first)).status_code == 200

            routing_clock.return_value += app.state.config.t_start

            async def respond(*, node_addr, **kwargs):
                if node_addr == "http://node1":
                    second = gossip_message("n2", incarnation=1)
                    second["table"][0]["status"] = "dead"
                    second["table"][1]["ready"] = False
                    assert (await client.post("/internal/gossip", json=second)).status_code == 200
                    if quarantine_elapsed:
                        routing_clock.return_value += app.state.config.t_start
                    return httpx.Response(503)
                return httpx.Response(200)

            upstream = AsyncMock(side_effect=respond)
            monkeypatch.setattr(UpstreamClient, "check", upstream)
            response = await client.post("/v1/check", headers={"X-User-Id": "demo-user"})

            assert response.status_code == (200 if quarantine_elapsed else 503)
            expected = ["http://node1", "http://node2"] if quarantine_elapsed else ["http://node1"]
            assert [call.kwargs["node_addr"] for call in upstream.await_args_list] == expected

    asyncio.run(check())


def test_membership_transitions_restart_quarantine_without_intermediate_reads(
    open_client, routing_clock
):
    async def check():
        async with open_client() as client:
            first = gossip_message(incarnation=1)
            assert (await client.post("/internal/gossip", json=first)).status_code == 200
            routing_clock.return_value = 114

            lost = gossip_message(incarnation=1)
            lost["table"][0]["status"] = "suspect"
            assert (await client.post("/internal/gossip", json=lost)).status_code == 200

            routing_clock.return_value = 115
            recovered = gossip_message(incarnation=1)
            recovered["table"][0].update(incarnation=2, ready=False)
            assert (await client.post("/internal/gossip", json=recovered)).status_code == 200

            routing_clock.return_value = 124
            invalid = gossip_message(node_ids=("n1",), incarnation=3)
            assert (await client.post("/internal/gossip", json=invalid)).status_code == 400
            assert (await client.post("/internal/gossip", json={"sender": "n1"})).status_code == 422
            state = (await client.get("/internal/state")).json()
            assert state["table"]["n1"] == {
                "status": "alive", "incarnation": 2, "ready": False,
            }
            assert state["quarantined_ids"] == ["n1"]
            assert state["routable_ids"] == ["n2"]

            routing_clock.reset_mock()
            routing_clock.side_effect = [127.99, 128]
            state = (await client.get("/internal/state")).json()
            assert state["quarantined_ids"] == ["n1"]
            assert state["routable_ids"] == ["n2"]
            routing_clock.assert_called_once_with()

            state = (await client.get("/internal/state")).json()
            assert state["quarantined_ids"] == []
            assert state["routable_ids"] == ["n1", "n2"]

    asyncio.run(check())


def test_periodic_arbiter_controls_http_routing_and_expires_fresh_tables(
    open_client, monkeypatch, routing_clock
):
    async def check():
        sleeping = asyncio.Queue()
        advance = asyncio.Queue()

        async def controlled_sleep(period):
            sleeping.put_nowait((period, asyncio.current_task()))
            await advance.get()

        monkeypatch.setattr(main, "sleep", controlled_sleep)
        monkeypatch.setattr(
            gossip_receiver, "time", SimpleNamespace(monotonic=routing_clock)
        )
        upstream = AsyncMock(return_value=httpx.Response(200))
        monkeypatch.setattr(UpstreamClient, "check", upstream)
        headers = {"X-User-Id": "demo"}
        async with open_client() as client:
            period, task = await asyncio.wait_for(sleeping.get(), timeout=2)
            assert period == 0.75
            for sender in ("n1", "n2"):
                message = gossip_message(sender, incarnation=2)
                for record in message["table"]:
                    if record["node_id"] != sender:
                        record.update(status="suspect", incarnation=1)
                assert (await client.post("/internal/gossip", json=message)).status_code == 200
            state = (await client.get("/internal/state")).json()
            assert state["active_group"] == ["n1", "n2"]
            assert state["quarantined_ids"] == ["n1", "n2"]

            routing_clock.return_value = 101
            advance.put_nowait(None)
            assert await asyncio.wait_for(sleeping.get(), timeout=2) == (period, task)
            state = (await client.get("/internal/state")).json()
            assert state["active_group"] == ["n1"]
            assert state["quarantined_ids"] == ["n1"]
            assert state["table"]["n2"]["status"] == "alive"
            assert (await client.post("/v1/check", headers=headers)).status_code == 503
            upstream.assert_not_awaited()

            routing_clock.return_value = 113
            assert (await client.get("/internal/state")).json()["routable_ids"] == ["n1"]
            assert (await client.post("/v1/check", headers=headers)).status_code == 200
            assert upstream.await_args.kwargs["node_addr"] == "http://node1"

            advance.put_nowait(None)
            assert await asyncio.wait_for(sleeping.get(), timeout=2) == (period, task)
            state = (await client.get("/internal/state")).json()
            assert state["active_group"] == state["quarantined_ids"] == state["routable_ids"] == []
            assert (await client.post("/v1/check", headers=headers)).status_code == 503
            upstream.assert_awaited_once()

        assert task.cancelled()

    asyncio.run(check())


def test_repeated_lifespans_cancel_arbiter_on_normal_and_exceptional_exit(
    open_client, monkeypatch
):
    async def check():
        sleeping = asyncio.Queue()

        async def controlled_sleep(period):
            sleeping.put_nowait(asyncio.current_task())
            await asyncio.Event().wait()

        monkeypatch.setattr(main, "sleep", controlled_sleep)
        async with open_client():
            first = await asyncio.wait_for(sleeping.get(), timeout=2)
            assert not first.done()

        assert first.cancelled()
        with pytest.raises(RuntimeError, match="lifespan body failed"):
            async with open_client():
                second = await asyncio.wait_for(sleeping.get(), timeout=2)
                assert second is not first
                assert not second.done()
                raise RuntimeError("lifespan body failed")

        assert second.cancelled()

    asyncio.run(check())


def test_lifespan_propagates_arbiter_failure(open_client, monkeypatch):
    async def check():
        started = asyncio.Event()

        async def failed_sleep(period):
            started.set()
            raise RuntimeError("arbiter failed")

        monkeypatch.setattr(main, "sleep", failed_sleep)
        with pytest.raises(RuntimeError, match="arbiter failed"):
            async with open_client():
                await asyncio.wait_for(started.wait(), timeout=2)

    asyncio.run(check())
