import json

from app.services.quarantine_manager import QuarantineManager


def test_empty_and_missing_removal(capsys):
    manager = QuarantineManager(13)
    manager.remove("n1")
    manager.expire(100)
    assert manager.next_expiration() is None
    assert manager.get_ids() == set()
    assert capsys.readouterr().out == ""


def test_deadlines_duplicates_and_copy():
    manager = QuarantineManager(13)
    manager.add("n1", 1.25)
    manager.add("n2", 2)
    manager.add("n1", 4)
    manager.get_ids().clear()
    assert manager.next_expiration() == 14.25
    manager.expire(14.249999)
    assert manager.get_ids() == {"n1", "n2"}
    manager.expire(14.25)
    assert manager.get_ids() == {"n2"}
    assert manager.next_expiration() == 15
    manager.expire(16)
    assert manager.next_expiration() is None


def test_simultaneous_expiration():
    manager = QuarantineManager(1)
    for node in ("n2", "n1", "n3"):
        manager.add(node, 5)
    manager.expire(6)
    assert manager.get_ids() == set()
    assert manager.next_expiration() is None


def test_remove_and_rejoin_log_actual_changes_only(capsys):
    manager = QuarantineManager(1.5)
    manager.add("n1", 1)
    manager.add("n1", 2)
    manager.remove("n1")
    manager.remove("n1")
    manager.add("n1", 2.25)
    assert manager.next_expiration() == 3.75
    manager.expire(5)
    manager.remove("n1")
    events = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    for event in events:
        assert event.pop("source") == "distributor"
        assert event.pop("node_id") == "n1"
        assert type(event.pop("ts_ns")) is int
    assert events == [
        {"event": "quarantine_started", "deadline_ns": 2_500_000_000},
        {"event": "quarantine_ended", "reason": "removed"},
        {"event": "quarantine_started", "deadline_ns": 3_750_000_000},
        {"event": "quarantine_ended", "reason": "expired"},
    ]
