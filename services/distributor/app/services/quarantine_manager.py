from ..events import log_event


class QuarantineManager:
    def __init__(self, t_start: float) -> None:
        self._t_start = t_start
        self._deadlines: dict[str, float] = {}
        self._next: float | None = None

    def add(self, node_id: str, now: float) -> None:
        if node_id in self._deadlines:
            return
        deadline = now + self._t_start
        self._deadlines[node_id] = deadline
        if self._next is None or deadline < self._next:
            self._next = deadline
        log_event("quarantine_started", node_id=node_id, deadline_ns=round(deadline * 1_000_000_000))

    def remove(self, node_id: str) -> None:
        deadline = self._deadlines.pop(node_id, None)
        if deadline is None:
            return
        if deadline == self._next:
            self._next = min(self._deadlines.values(), default=None)
        log_event("quarantine_ended", node_id=node_id, reason="removed")

    def expire(self, now: float) -> None:
        if self._next is None or now < self._next:
            return
        expired = [node for node, deadline in self._deadlines.items() if deadline <= now]
        for node in sorted(expired):
            del self._deadlines[node]
            log_event("quarantine_ended", node_id=node, reason="expired")
        self._next = min(self._deadlines.values(), default=None)

    def get_ids(self) -> set[str]:
        return set(self._deadlines)

    def next_expiration(self) -> float | None:
        return self._next
