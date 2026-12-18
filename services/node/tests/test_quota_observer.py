from app.services.membership.membership_table import MembershipView, Status
from app.services.rate_limiter.quota_calculator import QuotaCalculator
from app.services.rate_limiter.quota_observer import QuotaObserver


def test_observer_reports_hold_expiry_and_recovery_without_client_requests():
    members = [
        MembershipView("n1", Status.ALIVE, None),
        MembershipView("n2", Status.ALIVE, None),
        MembershipView("n3", Status.ALIVE, None),
        MembershipView("n4", Status.ALIVE, None),
    ]
    calculator = QuotaCalculator(100, 4, lambda: tuple(members), hold_ns=13)
    events = []
    observer = QuotaObserver(calculator, source="n1", emit=events.append)
    observer.observe(0)
    assert events == []

    members[3] = MembershipView("n4", Status.DEAD, 10)
    observer.observe(10)
    observer.observe(23)
    assert events == []

    observer.observe(24)
    observer.observe(25)
    assert events == [
        {"event": "quota_changed", "source": "n1", "ts_ns": 24, "n": 3, "q": 33},
    ]

    members[3] = MembershipView("n4", Status.ALIVE, None)
    observer.observe(26)
    observer.observe(27)
    assert events == [
        {"event": "quota_changed", "source": "n1", "ts_ns": 24, "n": 3, "q": 33},
        {"event": "quota_changed", "source": "n1", "ts_ns": 26, "n": 4, "q": 25},
    ]


def test_observer_uses_current_membership_at_an_old_hold_deadline():
    local = MembershipView("n1", Status.ALIVE, None)
    peer = MembershipView("n2", Status.ALIVE, None)
    calculator = QuotaCalculator(2, 2, lambda: (local, peer), hold_ns=10)
    events = []
    observer = QuotaObserver(calculator, source="n1", emit=events.append)
    observer.observe(0)

    peer = MembershipView("n2", Status.DEAD, 2)
    observer.observe(2)
    peer = MembershipView("n2", Status.ALIVE, None)
    observer.observe(11)
    observer.observe(13)

    assert events == []


def test_observer_reports_n_change_even_when_rounded_quota_stays_the_same():
    members = [MembershipView(f"n{i}", Status.ALIVE, None) for i in range(1, 5)]
    calculator = QuotaCalculator(4, 4, lambda: tuple(members), hold_ns=10)
    events = []
    observer = QuotaObserver(calculator, source="n1", emit=events.append)
    observer.observe(0)

    members[3] = MembershipView("n4", Status.DEAD, 1)
    observer.observe(12)

    assert events == [
        {"event": "quota_changed", "source": "n1", "ts_ns": 12, "n": 3, "q": 1},
    ]
