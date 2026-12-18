from collections import defaultdict, deque

from app.services.membership.membership_table import MembershipView, Status
from app.services.rate_limiter.quota_calculator import QuotaCalculator
from app.services.rate_limiter.rate_limiter import RateLimiter
from app.services.rate_limiter.request_version import RequestVersion
from app.services.rate_limiter.window_store import WindowStore


VERSION = RequestVersion(generation=1, issued_at_ns=0)


def test_limiter(make_quota_calculator):
    store = WindowStore(10, 10, defaultdict()) 
    quota_calculator = make_quota_calculator(9, 3)
    now_ns = 0
    limiter = RateLimiter(
        store, quota_calculator, clock_ns=lambda: now_ns, generation=1, tau_ns=100,
    )

    assert limiter.allow("A", VERSION).admitted_at_ns == 0
    now_ns = 5
    for i in range(2):
        assert limiter.allow("A", VERSION).admitted_at_ns == 5
    
    assert limiter.allow("A", VERSION).allowed == False

    now_ns = 11
    assert limiter.allow("A", VERSION).admitted_at_ns == 11


def test_users_keep_separate_usage_when_quota_grows():
    now_ns = 13
    members = (
        MembershipView("n1", Status.ALIVE, None),
        MembershipView("n2", Status.DEAD, 0),
    )
    calculator = QuotaCalculator(2, 2, membership_reader=lambda: members, hold_ns=13)
    store = WindowStore(10, 10, defaultdict(deque))
    limiter = RateLimiter(
        store, calculator, clock_ns=lambda: now_ns, generation=1, tau_ns=100,
    )

    assert limiter.allow("alice", VERSION).allowed
    assert not limiter.allow("alice", VERSION).allowed
    assert limiter.allow("bob", VERSION).allowed

    now_ns = 14
    assert limiter.allow("alice", VERSION).allowed
    assert not limiter.allow("alice", VERSION).allowed
    assert limiter.allow("bob", VERSION).allowed
    assert not limiter.allow("bob", VERSION).allowed


def test_quota_reduction_preserves_window_boundary():
    now_ns = 14
    local = MembershipView("n1", Status.ALIVE, None)
    peer = MembershipView("n2", Status.DEAD, 0)
    calculator = QuotaCalculator(2, 2, membership_reader=lambda: (local, peer), hold_ns=13)
    store = WindowStore(10, 10, defaultdict(deque))
    limiter = RateLimiter(
        store, calculator, clock_ns=lambda: now_ns, generation=1, tau_ns=100,
    )

    assert limiter.allow("alice", VERSION).allowed
    assert limiter.allow("alice", VERSION).allowed

    now_ns = 24
    peer = MembershipView("n2", Status.ALIVE, None)
    denied = limiter.allow("alice", VERSION)
    assert (denied.allowed, denied.n, denied.q, denied.admitted_at_ns) == (False, 2, 1, None)

    now_ns = 25
    admitted = limiter.allow("alice", VERSION)
    assert (admitted.allowed, admitted.n, admitted.q, admitted.admitted_at_ns) == (True, 2, 1, 25)
