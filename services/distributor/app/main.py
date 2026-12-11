import asyncio
from asyncio import sleep
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from time import monotonic

import httpx
from fastapi import FastAPI, Request, Response
from pydantic import BaseModel

from .clients.client_handler import ClientHandler
from .clients.gossip_receiver import GossipReceiver
from .config import Config
from .models.gossip import GossipRequest, GossipResponse, NodeStatus
from .services.active_group_arbiter import ActiveGroupArbiter
from .services.liveness_view import LivenessView
from .services.node_registry import NodeRegistry
from .services.round_robin_balancer import RoundRobinBalancer
from .services.routing_view import RoutingView
from .services.upstream_client import UpstreamClient


class MemberState(BaseModel):
    status: NodeStatus
    incarnation: int
    ready: bool


class DistributorState(BaseModel):
    table: dict[str, MemberState]
    active_group: list[str]
    quarantined_ids: list[str]
    routable_ids: list[str]


async def arbiter_loop(
    arbiter: ActiveGroupArbiter, routing_view: RoutingView, period: float
) -> None:
    while True:
        await sleep(period)
        if arbiter.update():
            routing_view.update()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    config = Config.from_env()
    registry = NodeRegistry()
    liveness_view = LivenessView(config)
    active_group_arbiter = ActiveGroupArbiter(config, registry, monotonic)
    routing_view = RoutingView(liveness_view, active_group_arbiter, config.t_start, monotonic)
    app.state.config = config
    app.state.node_registry = registry
    app.state.liveness_view = liveness_view
    app.state.active_group_arbiter = active_group_arbiter
    app.state.routing_view = routing_view
    app.state.gossip_receiver = GossipReceiver(config, registry, liveness_view, routing_view)
    app.state.balancer = RoundRobinBalancer()
    async with httpx.AsyncClient() as http_client:
        app.state.upstream_client = UpstreamClient(http_client, config.t_req)
        app.state.client_handler = ClientHandler(
            config, routing_view, app.state.balancer, app.state.upstream_client
        )
        task = asyncio.create_task(arbiter_loop(active_group_arbiter, routing_view, config.arbiter_period))
        try:
            yield
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


app = FastAPI(openapi_url=None, lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/check")
async def check(request: Request) -> Response:
    return await request.app.state.client_handler.handle(request)


@app.get("/internal/state")
async def internal_state(request: Request) -> DistributorState:
    state = request.app.state
    table = state.liveness_view.get_table()
    quarantined_ids, routable_ids = state.routing_view.get_snapshot()
    return DistributorState(
        table={
            node_id: MemberState(
                status=entry.status, incarnation=entry.incarnation, ready=entry.ready
            )
            for node_id, entry in table.items()
        },
        active_group=state.active_group_arbiter.get_active_group(),
        quarantined_ids=quarantined_ids,
        routable_ids=routable_ids,
    )


@app.post("/internal/gossip")
async def gossip(request: Request, message: GossipRequest) -> GossipResponse:
    return request.app.state.gossip_receiver.handle(message)
