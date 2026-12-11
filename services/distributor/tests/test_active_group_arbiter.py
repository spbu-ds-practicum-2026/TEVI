from itertools import permutations
from unittest.mock import Mock

import pytest

from app.config import Config
from app.models.gossip import NodeEntry
from app.services.active_group_arbiter import ActiveGroupArbiter
from app.services.liveness_view import LivenessView
from app.services.node_registry import NodeRegistry
from app.services.routing_view import RoutingView

IDS = ("n1", "n2", "n3", "n4")


def make_components(node_ids=IDS):
    config = Config(
        n0=len(node_ids), nodes={node_id: f"http://{node_id}" for node_id in node_ids},
        t_req=2, r_max=1, t=2, t_grace=1, g=0.5, t_view=1.5, arbiter_period=0.5,
    )
    registry = NodeRegistry()
    clock = Mock(return_value=100.0)
    return config, registry, clock, ActiveGroupArbiter(config, registry, clock)


def entry(node_id, status="alive", incarnation=1, ready=False):
    return NodeEntry(
        node_id=node_id, status=status, incarnation=incarnation,
        ready=ready, addr=f"http://{node_id}",
    )


def publish(registry, node_ids, groups, now):
    for group in groups:
        for sender in group:
            registry.put(
                sender,
                [entry(node_id, "alive" if node_id in group else "dead") for node_id in node_ids],
                now,
            )


def test_initial_and_empty_group_and_return_value():
    config, _, clock, arbiter = make_components(tuple(reversed(IDS)))
    group = arbiter.get_active_group()
    assert group == sorted(config.nodes)
    group.clear()
    assert arbiter.get_active_group() == list(IDS)

    assert arbiter.update() is True
    assert arbiter.get_active_group() == []
    clock.assert_called_once_with()
    assert arbiter.update() is False


@pytest.mark.parametrize("opinion", [None, "suspect", "dead"])
def test_edge_requires_two_alive_reports_and_preserves_isolated_vertices(opinion):
    tables = {"n1": [entry("n2")], "n2": [] if opinion is None else [entry("n1", opinion)]}

    graph = ActiveGroupArbiter._build_graph(tables)

    assert graph == {"n1": set(), "n2": set()}
    assert {frozenset(group) for group in ActiveGroupArbiter._connected_components(graph)} == {
        frozenset({"n1"}), frozenset({"n2"}),
    }


def test_edges_ignore_ready_incarnation_address_and_connect_transitively():
    tables = {
        "n1": [entry("n2", incarnation=9, ready=True)],
        "n2": [entry("n1"), entry("n3", incarnation=15)],
        "n3": [entry("n2").model_copy(update={"addr": "http://different"})],
        "n4": [entry("n1")],
    }
    graph = ActiveGroupArbiter._build_graph(tables)
    assert graph == {"n1": {"n2"}, "n2": {"n1", "n3"}, "n3": {"n2"}, "n4": set()}
    assert {frozenset(group) for group in ActiveGroupArbiter._connected_components(graph)} == {
        frozenset({"n1", "n2", "n3"}), frozenset({"n4"}),
    }
    assert ActiveGroupArbiter._connected_components({}) == []


def test_freshness_boundary_missing_sender_and_registry_unchanged():
    _, registry, clock, arbiter = make_components()
    first = [entry(node_id) for node_id in IDS]
    second = list(reversed(first))
    registry.put("n1", first, 99.5)
    registry.put("n2", second, 100)
    clock.return_value = 101

    assert arbiter.update()
    assert arbiter.get_active_group() == ["n1", "n2"]

    clock.return_value = 101.001
    assert arbiter.update()
    assert arbiter.get_active_group() == ["n2"]
    assert registry.latest("n1") == (first, 99.5)
    assert registry.latest("n2") == (second, 100)
    assert [record.node_id for record in first] == list(IDS)
    assert [record.node_id for record in second] == list(reversed(IDS))
    assert all(record.status == "alive" and not record.ready for record in first + second)


def test_sequential_topology_changes_keep_continuity():
    _, registry, clock, arbiter = make_components()
    steps = [
        ((IDS,), list(IDS), False),
        ((("n1", "n2"), ("n3", "n4")), ["n1", "n2"], True),
        ((("n1",), ("n2",), ("n3", "n4")), ["n1"], True),
        ((("n1", "n3", "n4"), ("n2",)), ["n1", "n3", "n4"], True),
        ((IDS,), list(IDS), True),
    ]
    for groups, expected, changed in steps:
        publish(registry, IDS, groups, clock.return_value)
        assert arbiter.update() is changed
        assert arbiter.get_active_group() == expected
        clock.return_value += 0.5


@pytest.mark.parametrize(
    ("groups", "expected"),
    [
        ((("n1", "n2"), ("n3", "n4", "n5", "n6")), ["n1", "n2"]),
        ((("n1",), ("n2", "n3", "n4"), ("n5", "n6")), ["n2", "n3", "n4"]),
    ],
)
def test_overlap_precedes_size_and_size_breaks_overlap_ties(groups, expected):
    node_ids = (*IDS, "n5", "n6")
    _, registry, clock, arbiter = make_components(node_ids)
    publish(registry, node_ids, (("n1", "n2"),), clock.return_value)
    assert arbiter.update()
    publish(registry, node_ids, groups, clock.return_value)

    assert arbiter.update() is (expected != ["n1", "n2"])
    assert arbiter.get_active_group() == expected


def test_lexicographic_tie_break_is_independent_of_table_order():
    groups = (("n2", "n4"), ("n10", "n3"))
    node_ids = tuple(node_id for group in groups for node_id in group)
    for order in permutations(groups):
        _, registry, clock, arbiter = make_components(tuple(reversed(node_ids)))
        publish(registry, node_ids, [tuple(reversed(group)) for group in order], clock.return_value)
        assert arbiter.update()
        assert arbiter.get_active_group() == ["n10", "n3"]


def test_previous_group_survives_repeated_empty_or_disjoint_rounds():
    _, registry, clock, arbiter = make_components()
    publish(registry, IDS, (("n1", "n2"), ("n3", "n4")), clock.return_value)
    assert arbiter.update()
    assert arbiter.get_active_group() == ["n1", "n2"]

    clock.return_value += 2
    publish(registry, IDS, (("n3", "n4"),), clock.return_value)
    assert arbiter.update()
    assert arbiter.get_active_group() == []
    assert not arbiter.update()
    clock.return_value += 2
    assert not arbiter.update()
    assert arbiter.get_active_group() == []

    publish(registry, IDS, (("n2", "n3"),), clock.return_value)
    assert arbiter.update()
    assert arbiter.get_active_group() == ["n2", "n3"]


def test_arbiter_updates_real_routing_and_preserves_quarantine():
    config, registry, clock, arbiter = make_components()
    liveness = LivenessView(config)
    liveness.update([entry(node_id) for node_id in IDS])
    routing = RoutingView(liveness, arbiter, config.t_start, clock)
    routing.update()

    def tick():
        if arbiter.update():
            routing.update()

    publish(registry, IDS, (IDS,), 100)
    tick()
    clock.return_value = 101
    publish(registry, IDS, (("n1", "n2"), ("n3", "n4")), 101)
    tick()
    assert routing.get_snapshot() == (["n1", "n2"], [])
    clock.return_value = 102
    tick()
    clock.return_value = 103
    assert routing.get_snapshot() == ([], ["n1", "n2"])

    publish(registry, IDS, (IDS,), 103)
    tick()
    assert routing.get_snapshot() == (["n3", "n4"], ["n1", "n2"])
    clock.return_value = 106
    tick()
    assert arbiter.get_active_group() == []
    assert routing.get_snapshot() == ([], [])

    publish(registry, IDS, (IDS,), 106)
    tick()
    assert routing.get_snapshot() == (list(IDS), [])
    clock.return_value = 109
    assert routing.get_snapshot() == ([], list(IDS))


@pytest.mark.parametrize("status", ["suspect", "dead"])
def test_aggregate_non_alive_status_does_not_affect_arbiter_graph(status):
    config, registry, clock, arbiter = make_components()
    publish(registry, IDS, (("n1", "n2"),), clock.return_value)
    liveness = LivenessView(config)
    liveness.update([entry("n1", status), entry("n2")])
    routing = RoutingView(liveness, arbiter, config.t_start, clock)

    assert arbiter.update()
    routing.update()
    assert arbiter.get_active_group() == ["n1", "n2"]
    assert routing.get_snapshot() == (["n2"], [])
    clock.return_value += config.t_start
    assert routing.get_routable_ids() == ["n2"]
