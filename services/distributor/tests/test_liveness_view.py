from itertools import permutations

import pytest

from app.config import Config
from app.models.gossip import NodeEntry
from app.services.liveness_view import LivenessView


@pytest.fixture
def config():
    return Config(
        n0=2,
        nodes={"n2": "http://node2:8080", "n1": "http://node1:8080"},
        t_req=2,
        r_max=0,
    )


def entry(node_id, incarnation=0, status="alive", ready=True):
    return NodeEntry(
        node_id=node_id, addr=f"http://gossip-{node_id}",
        incarnation=incarnation, status=status, ready=ready,
    )


def test_initial_view_is_empty(config):
    view = LivenessView(config)

    assert view.get_table() == {}
    assert view.live_nodes() == []


def test_live_nodes_returns_all_configured_nodes_after_ready_gossip(config):
    view = LivenessView(config)
    view.update([entry("n2"), entry("n1")])

    assert set(view.get_table()) == set(config.nodes)
    assert view.live_nodes() == ["n1", "n2"]
    view.live_nodes().clear()
    assert view.live_nodes() == ["n1", "n2"]


@pytest.mark.parametrize(
    ("first", "second", "expected"),
    [
        ((5, "alive", True), (6, "dead", False), (6, "dead", False)),
        ((5, "suspect", True), (5, "dead", False), (5, "dead", False)),
        ((5, "alive", True), (5, "suspect", False), (5, "suspect", False)),
        ((5, "alive", False), (5, "alive", True), (5, "alive", True)),
        ((5, "dead", True), (5, "dead", False), (5, "dead", True)),
        ((5, "dead", True), (6, "alive", False), (6, "alive", False)),
        ((5, "alive", False), (5, "alive", False), (5, "alive", False)),
    ],
)
def test_updates_merge_by_incarnation_status_and_readiness(config, first, second, expected):
    for pair in [(first, second), (second, first)]:
        view = LivenessView(config)
        for observation in pair:
            view.update([entry("n1", *observation), entry("n2")])

        result = view.get_table()["n1"]
        assert (result.incarnation, result.status, result.ready) == expected


def test_merge_is_independent_of_order_grouping_and_duplicates(config):
    tables = [
        [entry("n1", 1, "dead"), entry("n2", 4, "alive", False)],
        [entry("n1", 2, "alive", False), entry("n2", 3, "dead")],
        [entry("n1", 2, "alive"), entry("n2", 4, "alive")],
    ]
    expected = {
        node_id: entry(node_id, incarnation).model_copy(update={"addr": config.nodes[node_id]})
        for node_id, incarnation in [("n1", 2), ("n2", 4)]
    }
    for first, second, third in permutations(tables):
        view = LivenessView(config)
        view.update(first)
        view.update(second)
        view.update(third)
        assert view.get_table() == expected
        view.update(third)
        assert view.get_table() == expected

        partial = LivenessView(config)
        partial.update(second)
        partial.update(third)
        grouped = LivenessView(config)
        grouped.update(first)
        grouped.update(list(partial.get_table().values()))
        assert grouped.get_table() == expected


def test_each_update_uses_only_new_observations_and_preserves_winning_entries(config):
    view = LivenessView(config)
    first = [entry("n1", 2, "dead"), entry("n2", 1)]
    view.update(first)
    previous = view.get_table()
    first.clear()

    view.update([entry("n1", 1), entry("n2", 2, "suspect")])

    assert view.get_table()["n1"] == previous["n1"]
    assert view.get_table()["n2"].incarnation == 2
    assert view.get_table()["n2"].status == "suspect"


def test_failed_update_does_not_publish_partial_changes(config):
    view = LivenessView(config)
    view.update([entry("n1", ready=False), entry("n2")])
    expected = view.get_table()

    with pytest.raises(KeyError, match="n9"):
        view.update([entry("n1"), entry("n9")])

    assert view.get_table() == expected


def test_configured_addresses_and_defensive_copies(config):
    view = LivenessView(config)
    incoming = [entry("n1"), entry("n2")]
    view.update(incoming)
    snapshot = view.get_table()

    assert {node_id: record.addr for node_id, record in snapshot.items()} == config.nodes
    assert incoming[0].addr == "http://gossip-n1"
    incoming[0].ready = False
    snapshot["n2"].addr = "http://changed"
    snapshot["n2"].ready = False
    snapshot.pop("n1")

    assert view.live_nodes() == ["n1", "n2"]
    assert view.get_table()["n2"].addr == config.nodes["n2"]


@pytest.mark.parametrize(("status", "ready"), [("alive", False), ("suspect", True), ("dead", True)])
def test_live_nodes_excludes_ineligible_nodes(config, status, ready):
    view = LivenessView(config)
    view.update([entry("n1", status=status, ready=ready), entry("n2", ready=False)])

    assert view.live_nodes() == []

    view.update([entry("n2"), entry("n1", status=status, ready=ready)])

    assert view.live_nodes() == ["n2"]


def test_is_in_active_returns_true_for_every_configured_node(config):
    view = LivenessView(config)

    for node_id in config.nodes:
        assert view.is_in_active(node_id) is True


def test_continuously_live_returns_true_for_every_configured_node(config):
    view = LivenessView(config)

    for node_id in config.nodes:
        assert view.continuously_live(node_id) is True
