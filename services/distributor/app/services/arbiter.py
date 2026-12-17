import time
from collections.abc import Callable

from ..config import Config
from ..events import log_event
from ..models.gossip import NodeStatus
from .node_registry import NodeRegistry
from .quarantine_manager import QuarantineManager


class Arbiter:
    def __init__(
        self, config: Config, registry: NodeRegistry, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._registry = registry
        self._clock = clock
        self._t_view = config.t_view
        self._quarantine = QuarantineManager(config.t_start)
        # Keys are current vertices. Deadlines use the registry's monotonic seconds.
        self._expires_at: dict[str, float] = {}
        self._next_expiration: float | None = None
        self._active_group: list[str] = []
        self._routable_ids: list[str] = []

    def update_nodes(self, node_id: str) -> None:
        now = self._clock()
        latest = self._registry.latest(node_id)
        if latest is not None:
            table, received_at = latest
            deadline = received_at + self._t_view
            if now < deadline and any(
                entry.node_id == node_id and entry.status == NodeStatus.ALIVE for entry in table
            ):
                added = node_id not in self._expires_at
                self._expires_at[node_id] = deadline
                # A renewal may leave an earlier wake-up, never a later one.
                if self._next_expiration is None or deadline < self._next_expiration:
                    self._next_expiration = deadline
                if added:
                    self._recompute_active_group(now)
                    self._update_routing()
                return

        if node_id in self._expires_at:
            del self._expires_at[node_id]
            self._next_expiration = min(self._expires_at.values(), default=None)
            self._recompute_active_group(now)
            self._update_routing()

    def update_latencies(self) -> None:
        if self._next_expiration is None:
            return
        now = self._clock()
        while self._next_expiration is not None:
            quarantine = self._quarantine.next_expiration()
            at = self._next_expiration
            if quarantine is not None:
                at = min(at, quarantine)
            if at > now:
                return

            # Replay one logical instant, publishing only its final routing decision.
            if quarantine == at:
                self._quarantine.expire(at)
            expired = []
            if self._next_expiration == at:
                expired = [node for node, deadline in self._expires_at.items() if deadline <= at]
                for node in expired:
                    del self._expires_at[node]
                # A cached minimum may precede every deadline after a renewal.
                self._next_expiration = min(self._expires_at.values(), default=None)
                if expired:
                    self._recompute_active_group(at)
            if expired or quarantine == at:
                self._update_routing()

    def _recompute_active_group(self, now: float) -> None:
        current = set(self._expires_at)
        previous = set(self._active_group)
        if current == previous:
            return
        for node in sorted(previous - current):
            self._quarantine.remove(node)
        for node in sorted(current - previous):
            self._quarantine.add(node, now)
        self._active_group = sorted(current)
        log_event("active_group_changed", active_group=self._active_group)

    def _update_routing(self) -> None:
        quarantined = self._quarantine.get_ids()
        routable = [node for node in self._active_group if node not in quarantined]
        if routable != self._routable_ids:
            self._routable_ids = routable
            log_event("routing_changed", routable_ids=routable)

    def get_active_group(self) -> list[str]:
        self.update_latencies()
        return self._active_group.copy()

    def get_routable_ids(self) -> list[str]:
        self.update_latencies()
        return self._routable_ids.copy()
