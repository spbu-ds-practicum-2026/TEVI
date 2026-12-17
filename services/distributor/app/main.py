from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from time import monotonic

import httpx
from fastapi import FastAPI, Request, Response

from .clients.client_handler import ClientHandler
from .clients.gossip_receiver import GossipReceiver
from .config import Config
from .events import log_event
from .models.gossip import GossipRequest, GossipResponse
from .services.arbiter import Arbiter
from .services.node_registry import NodeRegistry
from .services.round_robin_balancer import RoundRobinBalancer
from .services.upstream_client import UpstreamClient


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    config = Config.from_env()
    app.state.config = config
    registry = NodeRegistry()
    arbiter = Arbiter(config, registry, monotonic)
    app.state.node_registry = registry
    app.state.arbiter = arbiter
    app.state.gossip_receiver = GossipReceiver(config, registry, arbiter, monotonic)
    app.state.balancer = RoundRobinBalancer()
    async with httpx.AsyncClient() as http_client:
        app.state.upstream_client = UpstreamClient(http_client, config.t_req)
        app.state.client_handler = ClientHandler(
            config, arbiter, registry, app.state.balancer, app.state.upstream_client
        )
        log_event(
            "init", nodes=sorted(config.nodes), active_group=arbiter.get_active_group(),
            routable_ids=arbiter.get_routable_ids(),
        )
        yield


app = FastAPI(openapi_url=None, lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/check")
async def check(request: Request) -> Response:
    return await request.app.state.client_handler.handle(request)


@app.post("/internal/gossip")
async def gossip(request: Request, message: GossipRequest) -> GossipResponse:
    return request.app.state.gossip_receiver.handle(message)
