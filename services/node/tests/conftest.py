import pytest

from app.services.membership.membership_table import MembershipView, Status
from app.services.rate_limiter.quota_calculator import QuotaCalculator
import logging
import pytest


@pytest.fixture(autouse=True)
def _events_propagate():
    lg = logging.getLogger("events")
    old = lg.propagate
    lg.propagate = True
    yield
    lg.propagate = old


@pytest.fixture
def make_quota_calculator():
    def make(limit: int, n_0: int) -> QuotaCalculator:
        members = tuple(
            MembershipView(f"n{node_number}", Status.ALIVE, None)
            for node_number in range(1, n_0 + 1)
        )
        return QuotaCalculator(limit, n_0, membership_reader=lambda: members, hold_ns=13)

    return make
