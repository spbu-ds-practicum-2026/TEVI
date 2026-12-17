import logging
import time
from collections.abc import Callable

from fastapi import HTTPException

from ..config import Config
from ..models.gossip import GossipRequest, GossipResponse, validate_gossip_context
from ..services.arbiter import Arbiter
from ..services.node_registry import NodeRegistry


logger = logging.getLogger(__name__)


class GossipReceiver:
    def __init__(
        self,
        config: Config,
        registry: NodeRegistry,
        arbiter: Arbiter,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._clock = clock
        self._config = config
        self._registry = registry
        self._arbiter = arbiter

    def handle(self, request: GossipRequest) -> GossipResponse:
        try:
            validate_gossip_context(request, self._config.nodes.keys())
        except ValueError as exc:
            logger.error("%s", exc)
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        self._arbiter.update_latencies()
        accepted = self._registry.put(
            node_id=request.sender, table=request.table, version=request.version, ts=self._clock()
        )
        if accepted:
            self._arbiter.update_nodes(request.sender)
        return GossipResponse(table=[])
