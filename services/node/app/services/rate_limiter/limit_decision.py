from typing import Literal


class LimitDecision:
    def __init__(
        self,
        allowed: bool,
        n: int | None,
        q: int | None,
        admitted_at_ns: int | None,
        *,
        reason: Literal["invalid_version", "quota_exhausted"] | None = None,
    ):
        self.allowed = allowed
        self.n = n
        self.q = q
        self.admitted_at_ns = admitted_at_ns
        self.reason = reason
