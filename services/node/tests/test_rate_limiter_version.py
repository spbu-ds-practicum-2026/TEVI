from collections import defaultdict, deque
from unittest.mock import Mock

import pytest

from app.services.rate_limiter.quota_calculator import QuotaCalculator
from app.services.rate_limiter.rate_limiter import RateLimiter
from app.services.rate_limiter.request_version import RequestVersion
from app.services.rate_limiter.window_store import WindowStore


GENERATION = 4
TAU_NS = 10
NOW_NS = 100


@pytest.fixture
def limiter_with_window(make_quota_calculator):
    windows = defaultdict(deque)
    store = WindowStore(20, 20, windows)
    limiter = RateLimiter(
        store,
        make_quota_calculator(1, 1),
        clock_ns=lambda: NOW_NS,
        generation=GENERATION,
        tau_ns=TAU_NS,
    )
    return limiter, windows


@pytest.mark.parametrize(
    ("age_ns", "allowed"),
    [(-1, False), (0, True), (TAU_NS - 1, True), (TAU_NS, False)],
)
def test_version_age_boundary(limiter_with_window, age_ns, allowed):
    limiter, windows = limiter_with_window
    version = RequestVersion(generation=GENERATION, issued_at_ns=NOW_NS - age_ns)

    decision = limiter.allow("alice", version)

    assert decision.allowed is allowed
    if allowed:
        assert decision.reason is None
        assert decision.admitted_at_ns == NOW_NS
        assert list(windows["alice"]) == [NOW_NS]
    else:
        assert decision.reason == "invalid_version"
        assert (decision.n, decision.q, decision.admitted_at_ns) == (None, None, None)
        assert not windows


@pytest.mark.parametrize("generation", [GENERATION - 1, GENERATION + 1])
def test_version_requires_current_generation(limiter_with_window, generation):
    limiter, windows = limiter_with_window

    decision = limiter.allow("alice", RequestVersion(generation=generation, issued_at_ns=NOW_NS))

    assert not decision.allowed
    assert decision.reason == "invalid_version"
    assert not windows


def test_invalid_version_does_not_spend_quota_and_takes_priority_over_quota(limiter_with_window):
    limiter, windows = limiter_with_window
    expired = RequestVersion(generation=GENERATION, issued_at_ns=NOW_NS - TAU_NS)
    fresh = RequestVersion(generation=GENERATION, issued_at_ns=NOW_NS)

    assert limiter.allow("alice", expired).reason == "invalid_version"
    assert limiter.allow("alice", fresh).allowed
    assert limiter.allow("alice", expired).reason == "invalid_version"
    assert limiter.allow("alice", fresh).reason == "quota_exhausted"
    assert list(windows["alice"]) == [NOW_NS]


def test_invalid_version_skips_quota_and_window():
    quota = Mock(spec=QuotaCalculator)
    store = Mock(spec=WindowStore)
    limiter = RateLimiter(store, quota, lambda: NOW_NS, generation=GENERATION, tau_ns=TAU_NS)

    decision = limiter.allow("alice", RequestVersion(generation=GENERATION, issued_at_ns=NOW_NS + 1))

    assert decision.reason == "invalid_version"
    quota.quota_ns.assert_not_called()
    store.prune_and_count.assert_not_called()
    store.record.assert_not_called()


def test_admission_reuses_one_clock_read():
    clock = Mock(side_effect=[NOW_NS, NOW_NS + 1])
    quota = Mock(spec=QuotaCalculator)
    quota.quota_ns.return_value = (1, 1)
    store = Mock(spec=WindowStore)
    store.prune_and_count.return_value = 0
    limiter = RateLimiter(store, quota, clock, generation=GENERATION, tau_ns=TAU_NS)
    version = RequestVersion(generation=GENERATION, issued_at_ns=NOW_NS - (TAU_NS - 1))

    decision = limiter.allow("alice", version)

    assert decision.allowed
    assert decision.admitted_at_ns == NOW_NS
    clock.assert_called_once_with()
    quota.quota_ns.assert_called_once_with(NOW_NS)
    store.prune_and_count.assert_called_once_with("alice", NOW_NS)
    store.record.assert_called_once_with("alice", NOW_NS)


def test_tau_must_be_positive():
    with pytest.raises(ValueError, match="tau_ns must be positive"):
        RateLimiter(
            WindowStore(20, 20, defaultdict(deque)),
            Mock(spec=QuotaCalculator),
            generation=GENERATION,
            tau_ns=0,
        )
