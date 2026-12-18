from ..models.gossip import GossipVersion, NodeEntry


class NodeRegistry:
    """
    Stores the latest gossip table received from each node.

    Stored and returned tables must be treated as read-only.
    No defensive copies are made.
    """

    def __init__(self) -> None:
        self._tables: dict[str, tuple[list[NodeEntry], float, GossipVersion]] = {}

    def put(
        self, node_id: str, table: list[NodeEntry], version: GossipVersion, ts: float
    ) -> bool:
        previous = self.get_version(node_id)
        if previous is not None and (version.generation, version.issued_at_ns) <= (
            previous.generation, previous.issued_at_ns
        ):
            return False
        self._tables[node_id] = (table, ts, version)
        return True

    def latest(self, node_id: str) -> tuple[list[NodeEntry], float] | None:
        record = self._tables.get(node_id)
        return record[:2] if record is not None else None

    def get_version(self, node_id: str) -> GossipVersion | None:
        record = self._tables.get(node_id)
        return record[2] if record is not None else None

    def all_fresh(self, now: float, t_view: float) -> dict[str, list[NodeEntry]]:
        return {
            node_id: table
            for node_id, (table, received_at, _) in self._tables.items()
            if now - received_at < t_view
        }
