import asyncio
import json
from pathlib import Path

import pytest

from app.config import Config
from app.main import app
from app.models.gossip import GossipRequest, NodeEntry
from app.services.liveness_view import LivenessView
from app.services.node_registry import NodeRegistry
from app.services.round_robin_balancer import RoundRobinBalancer


@pytest.fixture
def config_data():
    return {
        "n0": 1,
        "nodes": {"n1": "https://node1:8080"},
        "t_req": 1.5,
        "R_max": 1,
        "T": 2.5,
        "T_grace": 0.5,
        "g": 0.5,
        "T_view": 1.5,
        "arbiter_period": 0.5,
    }


@pytest.fixture
def config_path(tmp_path):
    return tmp_path / "cluster.json"


def test_load_cluster_config():
    path = Path(__file__).resolve().parents[2] / "config" / "cluster.json"
    raw = json.loads(path.read_bytes())
    config = Config.from_file(path)

    assert config.model_dump(by_alias=True) == {
        "n0": raw["n0"],
        "nodes": raw["nodes"],
        "t_req": raw["t_req"],
        "R_max": raw["R_max"],
        "T": raw["T"],
        "T_grace": raw["T_grace"],
        "g": 0.5,
        "T_view": 1.5,
        "arbiter_period": 0.5,
    }
    assert isinstance(config.t_req, float)
    assert config.r_max == raw["R_max"]
    assert config.t_start == raw["T"] + raw["T_grace"]


def test_load_from_env(monkeypatch, config_path, config_data):
    config_path.write_text(json.dumps(config_data), encoding="utf-8")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    assert Config.from_env().model_dump(by_alias=True) == config_data


@pytest.mark.parametrize("field", ["n0", "nodes", "t_req", "R_max", "T", "T_grace", "g", "T_view", "arbiter_period"])
def test_required_fields(config_path, config_data, field):
    del config_data[field]
    config_path.write_text(json.dumps(config_data), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"{field}\n  Field required"):
        Config.from_file(config_path)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("n0", 0),
        ("n0", -1),
        ("n0", 1.0),
        ("n0", "1"),
        ("n0", True),
        ("nodes", {}),
        ("nodes", []),
        ("nodes", {"": "http://node1:8080"}),
        ("nodes", {"   ": "http://node1:8080"}),
        ("nodes", {"n1": 8080}),
        ("nodes", {"n1": "node1:8080"}),
        ("nodes", {"n1": "/node1"}),
        ("nodes", {"n1": "ftp://node1:8080"}),
        ("nodes", {"n1": "http://"}),
        ("nodes", {"n1": "http:///node1"}),
        ("nodes", {"n1": "http:/node1"}),
        ("nodes", {"n1": "http://node 1:8080"}),
        ("nodes", {"n1": "http://node1:99999"}),
        ("t_req", 0),
        ("t_req", -1),
        ("t_req", "2"),
        ("t_req", True),
        ("t_req", float("nan")),
        ("t_req", float("inf")),
        ("t_req", float("-inf")),
        ("R_max", -1),
        ("R_max", 1.5),
        ("R_max", 2.0),
        ("R_max", "2"),
        ("R_max", True),
    ],
)
def test_invalid_field(config_path, config_data, field, value):
    config_data[field] = value
    config_path.write_text(json.dumps(config_data), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"\b{field}\b"):
        Config.from_file(config_path)


@pytest.mark.parametrize("field", ["T", "T_grace", "g", "T_view", "arbiter_period"])
@pytest.mark.parametrize("value", [0, -1, "2", True, float("nan"), float("inf"), float("-inf")])
def test_invalid_timer(config_path, config_data, field, value):
    config_data[field] = value
    config_path.write_text(json.dumps(config_data), encoding="utf-8")

    with pytest.raises(ValueError, match=rf"\b{field}\b"):
        Config.from_file(config_path)


def test_quarantine_duration_is_sum_of_configured_timers(config_data):
    assert Config.model_validate(config_data).t_start == 3.0


def test_rejects_non_finite_sum_of_quarantine_timers(config_data):
    config_data.update(T=1e308, T_grace=1e308)

    with pytest.raises(ValueError, match=r"T \+ T_grace must be finite"):
        Config.model_validate(config_data)


@pytest.mark.parametrize("r_max", [0, 3])
def test_retry_limit_accepts_non_negative_integers(config_path, config_data, r_max):
    config_data["R_max"] = r_max
    config_path.write_text(json.dumps(config_data), encoding="utf-8")

    assert Config.from_file(config_path).r_max == r_max


def test_node_count_mismatch(config_path, config_data):
    config_data["n0"] = 2
    config_path.write_text(json.dumps(config_data), encoding="utf-8")

    with pytest.raises(ValueError, match="n0 must equal the number of entries in nodes"):
        Config.from_file(config_path)


def test_invalid_json(config_path):
    config_path.write_text("{", encoding="utf-8")

    with pytest.raises(ValueError, match="Invalid JSON") as error:
        Config.from_file(config_path)
    assert str(config_path) in str(error.value)


def test_missing_file(monkeypatch, config_path):
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    with pytest.raises(FileNotFoundError) as error:
        Config.from_env()
    assert error.value.filename == str(config_path)


@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_config_path(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("CONFIG_PATH", raising=False)
    else:
        monkeypatch.setenv("CONFIG_PATH", value)

    with pytest.raises(RuntimeError, match="CONFIG_PATH"):
        Config.from_env()


def test_lifespan_initializes_components(monkeypatch, config_path, config_data):
    config_path.write_text(json.dumps(config_data), encoding="utf-8")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))
    monkeypatch.setattr(app, "state", type(app.state)())

    async def check_startup():
        async with app.router.lifespan_context(app):
            assert app.state.config.model_dump(by_alias=True) == config_data
            assert isinstance(app.state.liveness_view, LivenessView)
            assert isinstance(app.state.node_registry, NodeRegistry)
            assert isinstance(app.state.balancer, RoundRobinBalancer)
            assert app.state.liveness_view.get_table() == {}
            assert app.state.liveness_view.live_nodes() == []

            gossip = GossipRequest(sender="n1", table=[NodeEntry(
                node_id="n1", addr="node1:8080", status="alive", incarnation=1, ready=True,
            )])
            app.state.gossip_receiver.handle(gossip)

            saved_table, _ = app.state.node_registry.latest("n1")
            assert saved_table == gossip.table
            nodes = app.state.liveness_view.live_nodes()
            assert nodes == list(config_data["nodes"])
            assert app.state.balancer.pick("alice", nodes) == "n1"

    asyncio.run(check_startup())


def test_lifespan_rejects_invalid_config(monkeypatch, config_path):
    config_path.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("CONFIG_PATH", str(config_path))

    async def check_startup():
        async with app.router.lifespan_context(app):
            pytest.fail("Startup succeeded with invalid configuration")

    with pytest.raises(ValueError, match="Invalid cluster configuration"):
        asyncio.run(check_startup())


@pytest.mark.parametrize("field", ["T_view", "arbiter_period"])
def test_arbiter_timer_cannot_be_shorter_than_gossip(config_data, field):
    config_data[field] = 0.25
    with pytest.raises(ValueError, match=rf"{field} must be at least g"):
        Config.model_validate(config_data)


@pytest.mark.parametrize(("t_view", "period"), [(0.5, 0.5), (1.25, 0.75)])
def test_arbiter_timers_can_use_non_recommended_ratios(config_data, t_view, period):
    config_data.update(T_view=t_view, arbiter_period=period)
    config = Config.model_validate(config_data)

    assert config.t_view == t_view
    assert config.arbiter_period == period
