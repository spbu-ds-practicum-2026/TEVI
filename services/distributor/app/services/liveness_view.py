from ..config import Config
from ..models.gossip import NodeEntry, NodeStatus


_STATUS_RANK = {
    NodeStatus.ALIVE: 0,
    NodeStatus.SUSPECT: 1,
    NodeStatus.DEAD: 2,
}


class LivenessView:
    def __init__(self, config: Config) -> None:
        self._config = config
        self._table: dict[str, NodeEntry] = {}

    def update(self, table: list[NodeEntry]) -> None:
        merged = self._table.copy()
        for entry in table:
            node_id = entry.node_id
            address = self._config.nodes[node_id]
            current = merged.get(node_id)
            if current is None:
                merged[node_id] = entry.model_copy(update={"addr": address})
                continue

            incoming_rank = (entry.incarnation, _STATUS_RANK[entry.status])
            current_rank = (current.incarnation, _STATUS_RANK[current.status])
            if incoming_rank > current_rank:
                merged[node_id] = entry.model_copy(update={"addr": address})
            elif incoming_rank == current_rank and entry.ready and not current.ready:
                merged[node_id] = current.model_copy(update={"ready": True})

        self._table = merged

    def get_table(self) -> dict[str, NodeEntry]:
        return {node_id: entry.model_copy() for node_id, entry in self._table.items()}

    def live_nodes(self) -> list[str]:
        return sorted(
            node_id for node_id, entry in self._table.items()
            if entry.status == NodeStatus.ALIVE and entry.ready is True
        )

    def is_in_active(self, node_id: str) -> bool:
        """Temporarily treat every node as part of the active group."""
        return True

    def continuously_live(self, node_id: str) -> bool:
        """Temporarily treat every node as continuously live."""
        return True
