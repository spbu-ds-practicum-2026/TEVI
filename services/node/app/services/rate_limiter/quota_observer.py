from collections.abc import Callable
from typing import Literal, TypedDict

from .quota_calculator import QuotaCalculator


class QuotaChangedEvent(TypedDict):
    event: Literal["quota_changed"]
    source: str
    ts_ns: int
    n: int
    q: int


class QuotaObserver:
    """Track one node's effective quota and publish its transitions."""

    def __init__(
        self,
        calculator: QuotaCalculator,
        *,
        source: str,
        emit: Callable[[QuotaChangedEvent], None],
    ) -> None:
        self._calculator = calculator
        self._source = source
        self._emit = emit
        self._previous: tuple[int, int] | None = None

    def observe(self, now_ns: int) -> None:
        """Check after initialization, membership updates, and hold deadlines."""
        current = self._calculator.quota_ns(now_ns)
        if current == self._previous:
            return

        if self._previous is not None:
            n, q = current
            self._emit(
                {
                    "event": "quota_changed",
                    "source": self._source,
                    "ts_ns": now_ns,
                    "n": n,
                    "q": q,
                }
            )

        self._previous = current
