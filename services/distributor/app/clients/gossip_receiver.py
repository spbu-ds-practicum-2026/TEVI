import logging
import time

from fastapi import HTTPException

from ..config import Config
from ..models.gossip import GossipRequest, GossipResponse, validate_gossip_context
from ..services.liveness_view import LivenessView
from ..services.node_registry import NodeRegistry
from ..services.routing_view import RoutingView


logger = logging.getLogger(__name__)


class GossipReceiver:
    def __init__(
        self,
        config: Config,
        registry: NodeRegistry,
        liveness_view: LivenessView,
        routing_view: RoutingView,
    ) -> None:
        self._config = config
        self._registry = registry
        self._liveness_view = liveness_view
        self._routing_view = routing_view

    def handle(self, request: GossipRequest) -> GossipResponse:
        try:
            validate_gossip_context(request, self._config.nodes.keys())
        except ValueError as exc:
            logger.error("%s", exc)
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        self._registry.put(request.sender, request.table, time.monotonic())
        self._liveness_view.update(request.table)
        self._routing_view.update()
        return GossipResponse(
            table=[],
            is_in_active=True,
            continuously_live=True,
        )
