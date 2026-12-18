import json
from itertools import count
from unittest.mock import Mock

import pytest

from app.config import Config
from app.models.gossip import GossipVersion, NodeEntry, NodeStatus
from app.services.arbiter import Arbiter
from app.services.node_registry import NodeRegistry


@pytest.fixture
def cluster(request):
    config = Config(
        n0=4, nodes={n: f"http://{n}" for n in ("n1", "n2", "n3", "n4")},
        t=0.25, t_grace=getattr(request, "param", 0.25), t_view=1.5, t_req=2, r_max=2,
    )
    registry = NodeRegistry()
    clock = Mock(return_value=10.0)
    arbiter = Arbiter(config, registry, clock)

    sequence = count()

    def report(
        sender, status=NodeStatus.ALIVE, ready=False, incarnation=1, received_at=None,
        *, peers=None, missing=NodeStatus.DEAD,
    ):
        def opinion(node):
            if node == sender:
                return status
            return NodeStatus.ALIVE if peers is None or node in peers else missing

        table = [
            NodeEntry(
                node_id=node, addr=addr, ready=ready, incarnation=incarnation,
                status=opinion(node),
            )
            for node, addr in config.nodes.items()
        ]
        version = GossipVersion(generation=1, issued_at_ns=next(sequence))
        assert registry.put(sender, table, version, clock() if received_at is None else received_at)
        arbiter.update_nodes(sender)

    return arbiter, registry, clock, report


def test_empty_and_missing_reports(cluster):
    arbiter, _, _, _ = cluster
    arbiter.update_nodes("n1")
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == []


@pytest.mark.parametrize("ready", [True, False])
@pytest.mark.parametrize("status", [NodeStatus.SUSPECT, NodeStatus.DEAD])
def test_only_latest_self_status_matters(cluster, status, ready):
    arbiter, _, clock, report = cluster
    report("n2", status, ready, incarnation=20)
    assert arbiter.get_active_group() == []
    report("n2", ready=ready, incarnation=1)
    report("n1", incarnation=100)
    assert arbiter.get_active_group() == ["n1", "n2"]
    assert arbiter.get_routable_ids() == []
    clock.return_value = 10.5
    assert arbiter.get_routable_ids() == ["n1", "n2"]
    report("n2", status, ready)
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == ["n1"]


def test_sorted_defensive_lists(cluster):
    arbiter, _, clock, report = cluster
    for node in ("n3", "n1", "n2"):
        report(node)
    clock.return_value = 10.5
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
    clock.return_value = 10.75
    assert arbiter.get_routable_ids() == ["n1", "n2", "n3"]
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
    clock.return_value = 10.5
    assert arbiter.get_routable_ids() == ["n1"]
    clock.return_value = 11.0
    guard = Mock(spec=dict)
    monkeypatch.setattr(arbiter, "_expires_at", guard)
    monkeypatch.setattr(arbiter, "_graph", guard)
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


def test_renewal_and_group_changes_preserve_quarantine(cluster, monkeypatch):
    arbiter, _, clock, report = cluster
    report("n1")
    report("n2")
    clock.return_value = 10.25
    report("n3")
    report("n2", NodeStatus.SUSPECT)
    report("n2")
    recompute = Mock(wraps=arbiter._recompute_active_group)
    monkeypatch.setattr(arbiter, "_recompute_active_group", recompute)
    report("n1", ready=True, incarnation=4)
    clock.return_value = 10.499999
    assert arbiter.get_routable_ids() == []
    clock.return_value = 10.5
    assert arbiter.get_routable_ids() == ["n1"]
    clock.return_value = 10.75
    assert arbiter.get_routable_ids() == ["n1", "n2", "n3"]
    recompute.assert_not_called()


def test_lazy_replay_in_chronological_order(cluster, monkeypatch):
    arbiter, _, clock, report = cluster
    report("n1")
    report("n2")
    clock.return_value = 10.25
    report("n3")
    events = Mock()
    monkeypatch.setattr("app.services.arbiter.log_event", events)
    clock.return_value = 20.0
    assert arbiter.get_routable_ids() == []
    assert [(c.args[0], c.kwargs) for c in events.call_args_list] == [
        ("routing_changed", {"routable_ids": ["n1", "n2"]}),
        ("routing_changed", {"routable_ids": ["n1", "n2", "n3"]}),
        ("active_group_changed", {"active_group": ["n3"]}),
        ("routing_changed", {"routable_ids": ["n3"]}),
        ("active_group_changed", {"active_group": []}),
        ("routing_changed", {"routable_ids": []}),
    ]


@pytest.mark.parametrize("cluster", [1.25], indirect=True)
def test_equal_deadlines_expire_without_transient_routing(cluster, capsys):
    arbiter, _, clock, report = cluster
    report("n1")
    capsys.readouterr()
    clock.return_value = 11.5
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == []
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [e["event"] for e in events] == ["quarantine_ended", "active_group_changed"]
    assert events[0]["reason"] == "expired"


@pytest.mark.parametrize("cluster", [12.75], indirect=True)
def test_real_hold_survives_renewals_and_stale_cached_minimum(cluster, monkeypatch):
    arbiter, _, clock, report = cluster
    report("n1")
    update = Mock(wraps=arbiter._update_routing)
    monkeypatch.setattr(arbiter, "_update_routing", update)
    for second in range(11, 23):
        clock.return_value = second
        arbiter.update_latencies()
        report("n1")
    update.assert_not_called()
    clock.return_value = 23.0
    assert arbiter.get_routable_ids() == ["n1"]
    update.assert_called_once_with()


def components(arbiter):
    result = arbiter._find_components()
    assert sum(map(len, result)) == len(arbiter._graph)
    return {frozenset(c) for c in result}


@pytest.mark.parametrize("missing", [NodeStatus.SUSPECT, NodeStatus.DEAD])
def test_mutual_edges_and_vertex_removal(cluster, missing):
    arbiter, registry, _, report = cluster
    assert arbiter._graph == {}
    assert arbiter._find_components() == []
    report("n1")
    assert arbiter._graph == {"n1": set()}
    report("n2", peers=set(), missing=missing)
    assert arbiter._graph == {"n1": set(), "n2": set()}
    assert arbiter.get_active_group() == ["n1"]
    report("n2", ready=True, incarnation=45)
    assert arbiter._graph == {"n1": {"n2"}, "n2": {"n1"}}
    report("n1", peers=set(), missing=missing)
    assert arbiter._graph == {"n1": set(), "n2": set()}
    report("n1")
    report("n3")
    assert all(peers == arbiter._graph.keys() - {n} for n, peers in arbiter._graph.items())
    report("n1", missing)
    assert arbiter._graph == {"n2": {"n3"}, "n3": {"n2"}}
    report("n1", received_at=8.5)
    assert "n1" not in arbiter._graph
    assert registry.latest("n1") is not None


def test_incremental_edges_and_unchanged_topology(cluster, monkeypatch, capsys):
    arbiter, registry, clock, report = cluster
    for node in ("n1", "n2", "n3"):
        report(node)
    capsys.readouterr()
    find = Mock(wraps=arbiter._find_components)
    monkeypatch.setattr(arbiter, "_find_components", find)
    latest = Mock(wraps=registry.latest)
    monkeypatch.setattr(registry, "latest", latest)
    untouched = arbiter._graph["n3"]
    clock.return_value = 10.25
    report("n1", ready=True, incarnation=99)
    find.assert_not_called()
    latest.assert_called_once_with("n1")
    report("n1", peers={"n3"})
    assert arbiter._graph["n3"] is untouched
    assert untouched == {"n1", "n2"}
    assert arbiter._graph["n2"] == {"n3"}
    find.assert_called_once_with()
    assert capsys.readouterr().out == ""
    clock.return_value = 10.5
    assert arbiter.get_routable_ids() == ["n1", "n2", "n3"]
    find.assert_called_once_with()


def test_reference_survives_empty_group_and_inactive_changes(cluster, capsys):
    arbiter, _, clock, report = cluster
    assert arbiter._reference_group == {"n1", "n2", "n3", "n4"}
    report("n4", peers=set())
    capsys.readouterr()
    clock.return_value = 10.25
    report("n1")
    report("n2")
    report("n3")
    assert arbiter.get_active_group() == ["n4"]
    assert capsys.readouterr().out == ""
    clock.return_value = 10.5
    assert arbiter.get_routable_ids() == ["n4"]
    report("n4", NodeStatus.DEAD)
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == []
    report("n3", peers=set())
    assert arbiter.get_active_group() == []
    assert arbiter._reference_group == {"n4"}
    report("n4")
    assert arbiter.get_active_group() == ["n1", "n2", "n4"]
    assert arbiter.get_routable_ids() == []
    clock.return_value = 11
    assert arbiter.get_routable_ids() == ["n1", "n2", "n4"]


@pytest.mark.parametrize(
    ("reference", "routed", "left", "right", "winner"),
    [
        ({"a", "b", "c"}, {"c"}, {"a", "b"}, {"c"}, {"c"}),
        ({"a", "b", "c"}, set(), {"a", "d", "e"}, {"b", "c"}, {"b", "c"}),
        ({"a", "b"}, set(), {"a"}, {"b", "c"}, {"b", "c"}),
        ({"n2", "n10"}, set(), {"n2"}, {"n10"}, {"n10"}),
    ],
    ids=["routable", "reference", "size", "lexical"],
)
def test_selection_priorities(cluster, reference, routed, left, right, winner):
    arbiter, _, _, _ = cluster
    arbiter._reference_group = reference
    arbiter._active_group = sorted(reference)
    for node in reference - routed:
        arbiter._quarantine.add(node, 10)
    for order in ([left, right], [right, left]):
        assert arbiter._select_component(order) == winner


@pytest.mark.parametrize("order", [("n1", "n2", "n3"), ("n3", "n2", "n1")])
def test_bridge_expiry_counts_quarantine_ending_at_same_instant(cluster, order):
    arbiter, _, clock, report = cluster
    # n3 is already routable. n1 finishes quarantine exactly when the bridge n2 expires.
    for node in order:
        report(node, peers={"n2"} if node != "n2" else {"n1", "n3"})
    before = {node: peers.copy() for node, peers in arbiter._graph.items()}
    assert components(arbiter) == {frozenset(order)}
    assert arbiter._graph == before
    clock.return_value = 10.75
    assert arbiter.get_routable_ids() == ["n1", "n2", "n3"]
    report("n1", NodeStatus.DEAD)
    report("n3", peers={"n2"})
    clock.return_value = 11
    report("n1", peers={"n2"})
    assert arbiter.get_routable_ids() == ["n2", "n3"]
    clock.return_value = 11.5
    assert arbiter.get_active_group() == arbiter.get_routable_ids() == ["n1"]
    assert arbiter._graph == {"n1": set(), "n3": set()}


def test_one_search_per_distinct_expiration(cluster, monkeypatch):
    arbiter, _, clock, report = cluster
    for node in ("n1", "n2"):
        report(node)
    clock.return_value = 10.25
    report("n3")
    find = Mock(wraps=arbiter._find_components)
    monkeypatch.setattr(arbiter, "_find_components", find)
    clock.return_value = 12
    arbiter.update_latencies()
    assert find.call_count == 2
    assert arbiter._graph == {}


@pytest.mark.parametrize("order, winner", [
    (["n1", "n2", "n3", "n4"], "n3"),
    (["n4", "n3", "n2", "n1"], "n1"),
])
def test_successive_splits_depend_on_report_order(cluster, order, winner):
    arbiter, _, clock, report = cluster
    for node in order:
        report(node)
    clock.return_value = 10.5
    arbiter.update_latencies()
    for node in order:
        report(node, peers=set())
    assert arbiter.get_routable_ids() == [winner]


def test_scenario_9_successive_partitions_and_recovery(cluster):
    arbiter, _, clock, report = cluster
    all_nodes = {"n1", "n2", "n3", "n4"}

    def topology(*groups):
        for group in groups:
            for node in sorted(group):
                report(node, peers=group)
        assert components(arbiter) == {frozenset(group) for group in groups}
        assert arbiter.get_active_group() == sorted(groups[0])
        assert arbiter._reference_group == groups[0]

    topology(all_nodes)
    clock.return_value = 10.5
    assert arbiter.get_routable_ids() == sorted(all_nodes)
    topology({"n1", "n2"}, {"n3", "n4"})
    assert arbiter.get_routable_ids() == ["n1", "n2"]
    topology({"n1"}, {"n2"}, {"n3", "n4"})
    assert arbiter.get_routable_ids() == ["n1"]
    topology({"n1", "n3", "n4"}, {"n2"})
    assert arbiter.get_routable_ids() == ["n1"]
    clock.return_value = 10.75
    topology(all_nodes)
    assert arbiter.get_routable_ids() == ["n1"]
    clock.return_value = 11.0
    assert arbiter.get_routable_ids() == ["n1", "n3", "n4"]
    clock.return_value = 11.25
    assert arbiter.get_routable_ids() == sorted(all_nodes)
