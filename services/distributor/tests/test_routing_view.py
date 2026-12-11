from unittest.mock import Mock

import pytest

from app.config import Config
from app.models.gossip import NodeEntry
from app.services.active_group_arbiter import ActiveGroupArbiter
from app.services.liveness_view import LivenessView
from app.services.routing_view import RoutingView


@pytest.fixture
def components():
    config = Config(
        n0=3, nodes={node_id: f"http://{node_id}" for node_id in ("n3", "n2", "n1")},
        t=8, t_grace=2, t_req=2, r_max=1, g=0.5, t_view=1.5, arbiter_period=0.5,
    )
    liveness = LivenessView(config)
    arbiter = Mock(spec=ActiveGroupArbiter)
    arbiter.get_active_group.return_value = list(config.nodes)
    clock = Mock(return_value=100.0)
    return RoutingView(liveness, arbiter, config.t_start, clock), liveness, arbiter, clock


def entry(node_id, status="alive", incarnation=1, ready=False):
    return NodeEntry(
        node_id=node_id, addr=f"http://{node_id}", status=status,
        incarnation=incarnation, ready=ready,
    )


def test_starts_empty_and_expires_at_deadline_without_update(components):
    routing, liveness, _, clock = components
    assert routing.get_quarantined_ids() == []
    assert routing.get_routable_ids() == []

    liveness.update([entry("n2"), entry("n1", ready=True)])
    clock.reset_mock()
    routing.update()
    clock.assert_called_once_with()
    assert routing.get_snapshot() == (["n1", "n2"], [])

    clock.return_value = 109.99
    assert routing.get_quarantined_ids() == ["n1", "n2"]
    assert routing.get_routable_ids() == []

    clock.return_value = 110
    assert routing.get_quarantined_ids() == []
    assert routing.get_routable_ids() == ["n1", "n2"]


def test_duplicate_and_new_incarnation_do_not_extend_quarantine(components):
    routing, liveness, _, clock = components
    liveness.update([entry("n1")])
    routing.update()

    clock.return_value = 103
    liveness.update([entry("n1")])
    routing.update()
    clock.return_value = 107
    liveness.update([entry("n1", incarnation=2, ready=True)])
    routing.update()

    clock.return_value = 110
    assert routing.get_snapshot() == ([], ["n1"])


@pytest.mark.parametrize("status", ["suspect", "dead"])
def test_departure_clears_quarantine_and_routing_and_return_starts_over(components, status):
    routing, liveness, _, clock = components
    liveness.update([entry("n1"), entry("n2")])
    routing.update()
    clock.return_value = 105
    liveness.update([entry("n1", status=status), entry("n3")])
    routing.update()
    assert routing.get_snapshot() == (["n2", "n3"], [])

    clock.return_value = 110
    assert routing.get_snapshot() == (["n3"], ["n2"])
    liveness.update([entry("n2", status=status), entry("n1", incarnation=2)])
    routing.update()
    assert routing.get_snapshot() == (["n1", "n3"], [])

    clock.return_value = 115
    assert routing.get_snapshot() == (["n1"], ["n3"])
    clock.return_value = 120
    assert routing.get_snapshot() == ([], ["n1", "n3"])


def test_active_group_controls_candidates_and_restarts_quarantine(components):
    routing, liveness, arbiter, clock = components
    liveness.update([entry("n3"), entry("n2"), entry("n1")])
    arbiter.get_active_group.return_value = ["n1", "n2"]
    routing.update()
    assert routing.get_snapshot() == (["n1", "n2"], [])

    clock.return_value = 110
    assert routing.get_snapshot() == ([], ["n1", "n2"])
    arbiter.get_active_group.return_value = ["n3", "n2"]
    routing.update()
    assert routing.get_snapshot() == (["n3"], ["n2"])

    arbiter.get_active_group.return_value = []
    routing.update()
    assert routing.get_snapshot() == ([], [])

    arbiter.get_active_group.return_value = ["n1"]
    routing.update()
    assert routing.get_snapshot() == (["n1"], [])
    clock.return_value = 120
    assert routing.get_snapshot() == ([], ["n1"])


def test_lists_are_sorted_and_detached_from_state(components):
    routing, liveness, _, clock = components
    liveness.update([entry("n3"), entry("n2"), entry("n1")])
    routing.update()
    quarantined, routable = routing.get_snapshot()
    assert quarantined == ["n1", "n2", "n3"]
    quarantined.clear()
    routable.append("n9")
    routing.get_quarantined_ids().clear()
    assert routing.get_snapshot() == (["n1", "n2", "n3"], [])

    clock.return_value = 110
    routable = routing.get_routable_ids()
    assert routable == ["n1", "n2", "n3"]
    routable.clear()
    assert routing.get_snapshot() == ([], ["n1", "n2", "n3"])
