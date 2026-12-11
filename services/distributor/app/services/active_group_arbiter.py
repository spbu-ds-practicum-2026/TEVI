from collections.abc import Callable
from itertools import combinations

from ..config import Config
from ..models.gossip import NodeEntry, NodeStatus
from .node_registry import NodeRegistry


class ActiveGroupArbiter:
    def __init__(
        self, config: Config, registry: NodeRegistry, clock: Callable[[], float]
    ) -> None:
        self._registry = registry
        self._clock = clock
        self._t_view = config.t_view
        self._previous_active_group = set(config.nodes)
        self._active_group = self._previous_active_group

    def get_active_group(self) -> list[str]:
        return sorted(self._active_group)

    def update(self) -> bool:
        fresh_tables = self._registry.all_fresh(self._clock(), self._t_view)
        graph = self._build_graph(fresh_tables)
        selected = self._select_component(self._connected_components(graph))
        changed = selected != self._active_group
        self._active_group = selected
        if selected:
            self._previous_active_group = selected
        return changed

    @staticmethod
    def _build_graph(tables: dict[str, list[NodeEntry]]) -> dict[str, set[str]]:
        alive_by_sender = {
            sender: {entry.node_id for entry in table if entry.status == NodeStatus.ALIVE}
            for sender, table in tables.items()
        }
        graph: dict[str, set[str]] = {sender: set() for sender in tables}
        for left, right in combinations(graph, 2):
            if right in alive_by_sender[left] and left in alive_by_sender[right]:
                graph[left].add(right)
                graph[right].add(left)
        return graph

    @staticmethod
    def _connected_components(graph: dict[str, set[str]]) -> list[set[str]]:
        unvisited = set(graph)
        components = []
        while unvisited:
            root = unvisited.pop()
            component = {root}
            stack = [root]
            while stack:
                neighbors = graph[stack.pop()] & unvisited
                unvisited.difference_update(neighbors)
                component.update(neighbors)
                stack.extend(neighbors)
            components.append(component)
        return components

    def _select_component(self, components: list[set[str]]) -> set[str]:
        previous = self._previous_active_group
        return min(
            (component for component in components if component & previous),
            key=lambda component: (-len(component & previous), -len(component), min(component)),
            default=set(),
        )
