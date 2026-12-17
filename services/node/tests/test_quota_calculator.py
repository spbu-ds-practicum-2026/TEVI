import pytest

from app.services.membership.membership_table import MembershipView, Status
from app.services.rate_limiter.quota_calculator import QuotaCalculator


@pytest.fixture
def quota_calculator(make_quota_calculator):
    return [make_quota_calculator(10, 3), make_quota_calculator(9, 3)]


def test_accept(quota_calculator):
    assert all(x.quota_ns(3) == (3, 3) for x in quota_calculator)


def test_dead_node_counts_until_hold_has_elapsed():
    local = MembershipView("n1", Status.ALIVE, None)
    suspect = MembershipView("n2", Status.SUSPECT, None)
    alive = MembershipView("n3", Status.ALIVE, None)
    peer = MembershipView("n4", Status.ALIVE, None)
    calculator = QuotaCalculator(
        100, 4, membership_reader=lambda: (local, suspect, alive, peer), hold_ns=13
    )
    assert calculator.quota_ns(0) == (4, 25)

    peer = MembershipView("n4", Status.DEAD, 0)
    assert calculator.quota_ns(12) == (4, 25)
    assert calculator.quota_ns(13) == (4, 25)
    assert calculator.quota_ns(14) == (3, 33)


def test_recovered_node_reduces_quota_immediately():
    local = MembershipView("n1", Status.ALIVE, None)
    peer = MembershipView("n2", Status.DEAD, 0)
    calculator = QuotaCalculator(2, 2, membership_reader=lambda: (local, peer), hold_ns=13)
    now_ns = 14
    assert calculator.quota_ns(now_ns) == (1, 2)

    peer = MembershipView("n2", Status.ALIVE, None)
    assert calculator.quota_ns(now_ns) == (2, 1)
