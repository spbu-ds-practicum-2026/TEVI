import logging
from unittest.mock import Mock, call

import pytest
from fastapi import HTTPException

from app.clients import gossip_receiver
from app.clients.gossip_receiver import GossipReceiver
from app.config import Config
from app.models.gossip import GossipRequest, GossipResponse, GossipVersion, NodeEntry, NodeStatus
from app.services.arbiter import Arbiter
from app.services.node_registry import NodeRegistry


@pytest.fixture
def components():
    config = Config(
        n0=2, nodes={"n1": "http://node1", "n2": "http://node2"}, t=0.25, t_grace=0.25, t_view=1.5, t_req=2, r_max=0
    )
    registry = NodeRegistry()
    arbiter = Mock(spec=Arbiter)
    clock = Mock(return_value=10.25)
    return GossipReceiver(config, registry, arbiter, clock), registry, arbiter, clock


def make_gossip_request(
    *node_ids: str, incarnation: int = 0, sender: str = "n2", issued: int = 0
) -> GossipRequest:
    return GossipRequest(
        sender=sender,
        version=GossipVersion(generation=1, issued_at_ns=issued),
        table=[
            NodeEntry(
                node_id=node_id,
                addr=f"{node_id}:8080",
                status=NodeStatus.ALIVE,
                incarnation=incarnation,
            )
            for node_id in node_ids
        ],
    )


def test_handle_stores_table_and_receipt_time_under_sender(components, caplog):
    receiver, registry, _, clock = components
    request = make_gossip_request("n1", "n2")

    with caplog.at_level(logging.DEBUG, logger=gossip_receiver.__name__):
        response = receiver.handle(request)

    clock.assert_called_once_with()
    stored = registry.latest("n2")
    assert stored is not None
    assert stored[0] is request.table
    assert stored[1] == 10.25
    assert registry.latest("n1") is None
    assert response == GossipResponse(table=[])
    assert not caplog.records


def test_handle_replaces_table_and_receipt_time(components):
    receiver, registry, _, clock = components
    first = make_gossip_request("n1", "n2")
    second = make_gossip_request("n2", "n1", incarnation=1, issued=1)
    clock.side_effect = [10.25, 12.5]

    receiver.handle(first)
    receiver.handle(second)

    assert registry.latest("n2") == (second.table, 12.5)


def test_validates_then_expires_then_records_then_updates(components, monkeypatch):
    receiver, registry, arbiter, _ = components
    request = make_gossip_request("n2", "n1", sender="n1")
    calls = Mock()
    validate = Mock(wraps=gossip_receiver.validate_gossip_context)
    monkeypatch.setattr(gossip_receiver, "validate_gossip_context", validate)
    monkeypatch.setattr(registry, "put", Mock(wraps=registry.put))
    calls.attach_mock(validate, "validate")
    calls.attach_mock(arbiter, "arbiter")
    calls.attach_mock(registry.put, "put")

    receiver.handle(request)

    assert calls.mock_calls == [
        call.validate(request, {"n1", "n2"}),
        call.arbiter.update_latencies(),
        call.put(node_id="n1", table=request.table, version=request.version, ts=10.25),
        call.arbiter.update_nodes("n1"),
    ]
    assert registry.latest("n1") == (request.table, 10.25)
    assert registry.latest("n2") is None


@pytest.mark.parametrize("has_previous_table", [False, True], ids=["empty-registry", "with-table"])
def test_invalid_context_logs_error_and_keeps_registry_intact(
    components, caplog, has_previous_table
):
    receiver, registry, arbiter, clock = components
    if has_previous_table:
        receiver.handle(make_gossip_request("n1", "n2"))
    previous = registry.latest("n2")
    clock.reset_mock()
    arbiter.reset_mock()

    with pytest.raises(HTTPException) as error:
        receiver.handle(make_gossip_request("n2", "n9"))

    assert error.value.status_code == 400
    assert error.value.detail == (
        "Gossip table from sender 'n2' does not match cluster membership "
        "(missing=['n1'], unknown=['n9'])"
    )
    assert caplog.record_tuples == [
        (gossip_receiver.__name__, logging.ERROR, error.value.detail)
    ]
    assert registry.latest("n2") == previous
    clock.assert_not_called()
    assert arbiter.mock_calls == []


def test_value_error_from_arbiter_is_not_translated(components, monkeypatch):
    receiver, _, arbiter, _ = components
    error = ValueError("arbiter error")
    monkeypatch.setattr(arbiter, "update_nodes", Mock(side_effect=error))

    with pytest.raises(ValueError) as caught:
        receiver.handle(make_gossip_request("n1", "n2"))

    assert caught.value is error


@pytest.mark.parametrize("issued", [1, 2])
def test_rejected_version_only_processes_deadlines(components, issued):
    receiver, registry, arbiter, clock = components
    first = make_gossip_request("n1", "n2", issued=2)
    receiver.handle(first)
    arbiter.reset_mock()
    clock.return_value = 15
    rejected = make_gossip_request("n1", "n2", issued=issued, incarnation=99)
    assert receiver.handle(rejected).model_dump() == {"table": []}
    assert arbiter.mock_calls == [call.update_latencies()]
    assert registry.latest("n2") == (first.table, 10.25)
    assert registry.get_version("n2") == first.version
