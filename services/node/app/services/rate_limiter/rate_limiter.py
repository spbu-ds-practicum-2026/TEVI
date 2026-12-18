from collections.abc import Callable
from time import monotonic_ns

from .limit_decision import LimitDecision
from .quota_calculator import QuotaCalculator
from .request_version import RequestVersion
from .window_store import WindowStore


class RateLimiter:
    def __init__(
        self,
        store: WindowStore,
        quota_calculator: QuotaCalculator,
        clock_ns: Callable[[], int] = monotonic_ns,
        *,
        generation: int,
        tau_ns: int,
    ):
        if tau_ns <= 0:
            raise ValueError("tau_ns must be positive")

        self.store = store
        self.quota_calculator = quota_calculator
        self.clock_ns = clock_ns
        self.generation = generation
        self.tau_ns = tau_ns

    def allow(self, user_id: str, version: RequestVersion) -> LimitDecision:
        now_ns = self.clock_ns()
        age_ns = now_ns - version.issued_at_ns
        if version.generation != self.generation or not 0 <= age_ns < self.tau_ns:
            return LimitDecision(False, None, None, None, reason="invalid_version")

        n, q = self.quota_calculator.quota_ns(now_ns)
        user_req = self.store.prune_and_count(user_id, now_ns)
        if user_req >= q:
            return LimitDecision(False, n, q, None, reason="quota_exhausted")

        self.store.record(user_id, now_ns)
        return LimitDecision(True, n, q, now_ns)
