from collections import defaultdict, deque

import pytest

from app.services.rate_limiter.rate_limiter import RateLimiter
from app.services.rate_limiter.request_version import RequestVersion
from app.services.rate_limiter.window_store import WindowStore


VERSION = RequestVersion(generation=1, issued_at_ns=0)


@pytest.mark.parametrize(("limit", "nodes", "quota"), [(100, 4, 25), (10, 4, 2), (4, 4, 1)])
def test_quota_rounds_down_with_unchanged_membership(limit, nodes, quota, make_quota_calculator):
    calculator = make_quota_calculator(limit, nodes)

    assert calculator.quota_ns(0) == (nodes, quota)
    assert calculator.quota_ns(10_000_000_000) == (nodes, quota)


def test_users_have_independent_quotas_and_decisions_expose_quota(make_quota_calculator):
    store = WindowStore(10, 10, defaultdict(deque))
    limiter = RateLimiter(
        store, make_quota_calculator(3, 2), clock_ns=lambda: 4, generation=1, tau_ns=100,
    )

    first = limiter.allow("alice", VERSION)
    denied = limiter.allow("alice", VERSION)
    other = limiter.allow("bob", VERSION)

    assert (first.allowed, first.n, first.q, first.admitted_at_ns) == (True, 2, 1, 4)
    assert (denied.allowed, denied.n, denied.q, denied.admitted_at_ns) == (False, 2, 1, None)
    assert other.allowed


def test_rejected_requests_do_not_extend_the_window(make_quota_calculator):
    now_ns = 0
    store = WindowStore(10, 10, defaultdict(deque))
    limiter = RateLimiter(
        store, make_quota_calculator(1, 1), clock_ns=lambda: now_ns, generation=1, tau_ns=100,
    )

    assert limiter.allow("alice", VERSION).allowed
    now_ns = 9
    assert not limiter.allow("alice", VERSION).allowed
    now_ns = 10
    assert not limiter.allow("alice", VERSION).allowed
    now_ns = 11
    assert limiter.allow("alice", VERSION).admitted_at_ns == 11


def test_idle_cleanup_does_not_release_quota_at_the_window_boundary(make_quota_calculator):
    now_ns = 0
    store = WindowStore(10, 10, defaultdict(deque))
    limiter = RateLimiter(
        store, make_quota_calculator(1, 1), clock_ns=lambda: now_ns, generation=1, tau_ns=100,
    )
    assert limiter.allow("alice", VERSION).allowed

    now_ns = 10
    assert store.evict_idle(now_ns) == 0
    assert not limiter.allow("alice", VERSION).allowed
    now_ns = 11
    assert store.evict_idle(now_ns) == 1
    assert limiter.allow("alice", VERSION).allowed


def test_idle_cleanup_uses_last_admission_and_leaves_active_user_intact():
    windows = defaultdict(deque)
    store = WindowStore(10, 20, windows)
    store.record("idle", 0)
    store.record("active", 0)
    store.record("active", 15)

    assert store.evict_idle(20) == 0
    assert store.evict_idle(21) == 1
    assert "idle" not in windows
    assert store.prune_and_count("active", 21) == 1
    assert store.evict_idle(21) == 0


def test_count_for_unknown_user_does_not_create_empty_window():
    windows = defaultdict(deque)
    store = WindowStore(10, 10, windows)

    assert store.prune_and_count("unknown", 0) == 0
    assert not windows
