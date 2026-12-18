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
        self._graph: dict[str, set[str]] = {}
        # Index one-way observations, including peers that have not yet sent a table.
        self._alive_by_sender: dict[str, set[str]] = {}
        self._reference_group = set(config.nodes)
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
            alive = {entry.node_id for entry in table if entry.status == NodeStatus.ALIVE}
            if now < deadline and node_id in alive:
                self._expires_at[node_id] = deadline
                # A renewal may leave an earlier wake-up, never a later one.
                if self._next_expiration is None or deadline < self._next_expiration:
                    self._next_expiration = deadline
                if self._update_vertex(node_id, alive):
                    self._recompute_active_group(now)
                    self._update_routing()
                return

        if node_id in self._graph:
            self._remove_vertex(node_id)
            self._next_expiration = min(self._expires_at.values(), default=None)
            self._recompute_active_group(now)
            self._update_routing()

    def _update_vertex(self, node_id: str, alive: set[str]) -> bool:
        self._alive_by_sender[node_id] = alive
        neighbors = {
            peer for peer in alive
            if peer != node_id and peer in self._graph and node_id in self._alive_by_sender[peer]
        }
        if self._graph.get(node_id) == neighbors:
            return False

        previous = self._graph.get(node_id, set())
        for peer in previous - neighbors:
            self._graph[peer].remove(node_id)
        for peer in neighbors - previous:
            self._graph[peer].add(node_id)
        self._graph[node_id] = neighbors
        return True

    def _remove_vertex(self, node_id: str) -> None:
        for peer in self._graph.pop(node_id):
            self._graph[peer].remove(node_id)
        del self._alive_by_sender[node_id]
        del self._expires_at[node_id]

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
                    self._remove_vertex(node)
                # A cached minimum may precede every deadline after a renewal.
                self._next_expiration = min(self._expires_at.values(), default=None)
                if expired:
                    self._recompute_active_group(at)
            if expired or quarantine == at:
                self._update_routing()

    def _find_components(self) -> list[set[str]]:
        components: list[set[str]] = []
        unseen = set(self._graph)
        while unseen:
            root = unseen.pop()
            component = {root}
            stack = [root]
            while stack:
                node = stack.pop()
                for peer in self._graph[node]:
                    if peer in unseen:
                        unseen.remove(peer)
                        component.add(peer)
                        stack.append(peer)
            components.append(component)
        return components

    def _select_component(self, components: list[set[str]]) -> set[str]:
        # At a shared deadline the cached routing list still predates quarantine expiry.
        previous_routable = set(self._active_group) - self._quarantine.get_ids()
        eligible = (c for c in components if not c.isdisjoint(self._reference_group))
        return min(
            eligible,
            key=lambda c: (
                -len(c & previous_routable),
                -len(c & self._reference_group),
                -len(c),
                min(c),
            ),
            default=set(),
        )

    def _recompute_active_group(self, now: float) -> None:
        current = self._select_component(self._find_components())
        previous = set(self._active_group)
        if current == previous:
            return
        for node in sorted(previous - current):
            self._quarantine.remove(node)
        for node in sorted(current - previous):
            self._quarantine.add(node, now)
        self._active_group = sorted(current)
        if current:
            self._reference_group = current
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
