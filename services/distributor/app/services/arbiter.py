import time
from collections.abc import Callable

from ..config import Config
from ..events import log_event
from ..models.gossip import NodeStatus
from .node_registry import NodeRegistry


class Arbiter:
    def __init__(
        self, config: Config, registry: NodeRegistry, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._registry = registry
        self._clock = clock
        self._t_view = config.t_view
        # Keys are current vertices. Deadlines use the registry's monotonic seconds.
        self._expires_at: dict[str, float] = {}
        self._next_expiration: float | None = None
        self._active_group: list[str] = []
        self._routable_ids: list[str] = []

    def update_nodes(self, node_id: str) -> None:
        latest = self._registry.latest(node_id)
        if latest is not None:
            table, received_at = latest
            deadline = received_at + self._t_view
            if self._clock() < deadline and any(
                entry.node_id == node_id and entry.status == NodeStatus.ALIVE for entry in table
            ):
                added = node_id not in self._expires_at
                self._expires_at[node_id] = deadline
                # A renewal may leave an earlier wake-up, never a later one.
                if self._next_expiration is None or deadline < self._next_expiration:
                    self._next_expiration = deadline
                if added:
                    self._publish()
                return

        if node_id in self._expires_at:
            del self._expires_at[node_id]
            self._next_expiration = min(self._expires_at.values(), default=None)
            self._publish()

    def update_latencies(self) -> None:
        if self._next_expiration is None:
            return
        now = self._clock()
        if now < self._next_expiration:
            return

        expired = [node for node, deadline in self._expires_at.items() if deadline <= now]
        for node in expired:
            del self._expires_at[node]
        self._next_expiration = min(self._expires_at.values(), default=None)
        if expired:
            self._publish()

    def _publish(self) -> None:
        self._active_group = sorted(self._expires_at)
        self._routable_ids = self._active_group.copy()
        log_event("active_group_changed", active_group=self._active_group)
        log_event("routing_changed", routable_ids=self._routable_ids)

    def get_active_group(self) -> list[str]:
        self.update_latencies()
        return self._active_group.copy()

    def get_routable_ids(self) -> list[str]:
        self.update_latencies()
        return self._routable_ids.copy()
