from unittest.mock import Mock

import pytest

from app.config import Config
from app.models.gossip import NodeEntry, NodeStatus
from app.services.arbiter import Arbiter
from app.services.node_registry import NodeRegistry


@pytest.fixture
def cluster():
    config = Config(
        n0=3, nodes={n: f"http://{n}" for n in ("n1", "n2", "n3")},
        t_view=1.5, t_req=2, r_max=2,
    )
    registry = NodeRegistry()
    clock = Mock(return_value=10.0)
    arbiter = Arbiter(config, registry, clock)

    def report(sender, status=NodeStatus.ALIVE, ready=False, incarnation=1, received_at=None):
        table = [
            NodeEntry(
                node_id=node, addr=addr, ready=ready, incarnation=incarnation,
                status=status if node == sender else NodeStatus.DEAD,
            )
            for node, addr in config.nodes.items()
        ]
        registry.put(sender, table, clock() if received_at is None else received_at)
        arbiter.update_nodes(sender)

    return arbiter, registry, clock, report


def test_empty_and_missing_reports(cluster):
    arbiter, _, _, _ = cluster
    arbiter.update_nodes("n1")
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == []


@pytest.mark.parametrize("ready", [True, False])
@pytest.mark.parametrize("status", [NodeStatus.SUSPECT, NodeStatus.DEAD])
def test_only_latest_self_status_matters(cluster, status, ready):
    arbiter, _, _, report = cluster
    report("n2", status, ready, incarnation=20)
    assert arbiter.get_active_group() == []
    report("n2", ready=ready, incarnation=1)
    report("n1", incarnation=100)  # n1 reports n2 dead.
    assert arbiter.get_routable_ids() == ["n1", "n2"]
    report("n2", status, ready)
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == ["n1"]


def test_sorted_defensive_lists(cluster):
    arbiter, _, _, report = cluster
    for node in ("n3", "n1", "n2"):
        report(node)
    arbiter.get_active_group().clear()
    arbiter.get_routable_ids().append("n4")
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == ["n1", "n2", "n3"]


def test_expiration_boundary_archive_and_return(cluster):
    arbiter, registry, clock, report = cluster
    report("n1")
    original = registry.latest("n1")
    clock.return_value = 11.499999999
    assert arbiter.get_routable_ids() == ["n1"]
    clock.return_value = 11.5
    assert arbiter.get_active_group() == []
    assert registry.latest("n1") == original
    arbiter.update_nodes("n1")
    assert arbiter.get_routable_ids() == []
    report("n1")
    assert arbiter.get_active_group() == ["n1"]


def test_renewal_and_simultaneous_expirations(cluster, capsys):
    arbiter, _, clock, report = cluster
    report("n1")
    clock.return_value = 10.25
    report("n2")
    report("n3")
    capsys.readouterr()
    clock.return_value = 11.0
    report("n1", ready=True, incarnation=2)
    clock.return_value = 11.5
    assert arbiter.get_active_group() == ["n1", "n2", "n3"]
    assert capsys.readouterr().out == ""
    clock.return_value = 11.75
    assert arbiter.get_routable_ids() == ["n1"]
    assert len(capsys.readouterr().out.splitlines()) == 2
    clock.return_value = 12.5
    assert arbiter.get_routable_ids() == []
    assert arbiter._next_expiration is None


def test_no_scan_before_deadline(cluster, monkeypatch):
    arbiter, registry, clock, report = cluster
    report("n1")
    clock.return_value = 11.0
    guard = Mock(spec=dict)
    monkeypatch.setattr(arbiter, "_expires_at", guard)
    monkeypatch.setattr(registry, "latest", Mock())
    monkeypatch.setattr(registry, "all_fresh", Mock())
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == ["n1"]
    assert guard.mock_calls == []
    registry.latest.assert_not_called()
    registry.all_fresh.assert_not_called()


def test_earlier_deadline_on_replacement(cluster):
    arbiter, _, clock, report = cluster
    report("n1")
    report("n2", received_at=9.5)
    clock.return_value = 11.0
    assert arbiter.get_active_group() == ["n1"]
    report("n1", received_at=9.0)
    assert arbiter.get_routable_ids() == []
