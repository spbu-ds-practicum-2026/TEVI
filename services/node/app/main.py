from __future__ import annotations

import sys
import asyncio
import json
import logging
from collections import defaultdict, deque
import inspect

from .clock import clock_ns, wall_ms
from .config import NodeConfig
from .handler import NodeHandler
from .transport import Transport
from .services.membership.gossip import GossipService
from .services.membership.membership_table import MembershipTable
from .services.rate_limiter.quota_calculator import QuotaCalculator
from .services.rate_limiter.rate_limiter import RateLimiter
from .services.rate_limiter.window_store import WindowStore
from .services.membership.detector import FailureDetector
from .generation import next_generation

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("app")

log_events = logging.getLogger("events")
log_events.propagate = False
_ev = logging.StreamHandler(sys.stdout)
_ev.setFormatter(logging.Formatter("%(message)s"))
log_events.addHandler(_ev)
log_events.setLevel(logging.INFO)

def build_limiter(cfg: NodeConfig, table: MembershipTable, generation: int = 0):
    window_ns = cfg.window_ns
    store = WindowStore(
        window_ns=window_ns,
        idle_ttl_ns=window_ns,
        windows=defaultdict(deque),
    )
    quota_calculator = QuotaCalculator(
        limit=cfg.L,
        n_0=cfg.n0,
        membership_reader=table.read_membership,
        hold_ns=cfg.hold_ns,
    )
    # TEMP: детект нового конструктора убрать на мерже, оставить прямые kwargs
    extra = {}
    params = inspect.signature(RateLimiter.__init__).parameters
    if "generation" in params:
        extra["generation"] = generation
    if "tau_ns" in params:
        extra["tau_ns"] = cfg.tau_ns
    limiter = RateLimiter(store=store, quota_calculator=quota_calculator,
                          clock_ns=clock_ns, **extra)
    log.info("лимитер: L=%d, n_0=%d, окно %.1fс", cfg.L, cfg.n0, cfg.T_s)
    return limiter, store


async def _ticker(table: MembershipTable, interval_s: float) -> None:
    while True:
        table.sweep()
        await asyncio.sleep(interval_s)


async def _evictor(store, interval_s: float) -> None:
    while True:
        await asyncio.sleep(interval_s)
        removed = store.evict_idle(clock_ns())
        if removed:
            log.debug("evict_idle: удалено %d простаивающих окон", removed)


async def _hold_timer(notify, hold_ns: int) -> None:
    while True:
        await asyncio.sleep(hold_ns / 1_000_000_000)
        notify()


def _make_gossip_route(gossip: GossipService):
    async def route(raw: bytes, headers: dict):
        try:
            payload = json.loads(raw)
        except ValueError:
            return 400, {"error": "invalid json"}
        return await gossip.on_gossip(payload)
    return route


def _log_init(cfg, table, generation, limiter):
    n, q = limiter.quota_calculator.quota_ns(clock_ns())
    log_events.info(json.dumps({
        "event": "init", "source": cfg.self_id, "ts_ns": clock_ns(),
        "started_at_ns": table.started_at_ns, "generation": generation,
        "n": n, "q": q,
        "table": [{"node_id": e.node_id, "status": e.status.name.lower(),
                   "incarnation": e.incarnation} for e in table.snapshot()],
    }, ensure_ascii=False))


async def main() -> None:
    cfg = NodeConfig.load()      # M4: общий config/cluster.json через CONFIG_PATH, NODE_ID из env
    generation = next_generation(cfg.generation_path)

    table = MembershipTable(
        self_id=cfg.self_id,
        nodes=cfg.nodes,
        clock_ns=clock_ns,
        wall_ms=wall_ms,
        t_start_s=cfg.t_start_s,
        pause_gap_s=cfg.pause_gap_s,
        protect_s=cfg.T_s,
    )
    table.init_from_config()

    limiter, store = build_limiter(cfg, table, generation)

    transport = Transport(host=cfg.host, port=cfg.port,
                          default_timeout_s=cfg.gossip_timeout_s)
    gossip = GossipService(
        table, transport,
        self_id=cfg.self_id,
        nodes=cfg.nodes,
        distributor_addr=cfg.distributor_addr,
        g_s=cfg.g_s, f=cfg.f,
        gossip_timeout_s=cfg.gossip_timeout_s,
        t_reprobe_s=cfg.T_reprobe_s,
        generation=generation,
        clock_ns=clock_ns,
    )
    detector = FailureDetector(
        table, transport, gossip,
        self_id=cfg.self_id, nodes=cfg.nodes,
        p_s=cfg.p_s, t_ping_s=cfg.t_ping_s, k=cfg.k,
        T_susp_s=cfg.T_susp_s, clock_ns=clock_ns,
        watch_interval_s=cfg.sweep_interval_s,
    )
    table.on_self_suspect = detector.refute
    table.on_pause = detector.reset_after_pause

    transport.register("/internal/ping", detector.on_ping)
    transport.register("/internal/ping-req", detector.on_ping_req)
    handler = NodeHandler(
        table, limiter, transport,
        self_id=cfg.self_id,
        target_addr=cfg.target_addr,
        handle_timeout_s=cfg.t_handle_s,
    )

    transport.register("/internal/gossip", _make_gossip_route(gossip))
    transport.register("/internal/check", handler.handle)
    # Этап 2 /internal/ping, /internal/ping-req + table.on_self_suspect = detector.refute

    log.info("узел %s запущен: узлов=%d, L=%d, T=%.1fс, T_start=%.1fс",
             cfg.self_id, cfg.n0, cfg.L, cfg.T_s, cfg.t_start_s)
    _log_init(cfg, table, generation, limiter)
    observer = None   # TODO: наблюдатель квоты подставить когда егор даст интерфейс

    def notify() -> None:
        if observer is not None:
            observer.observe(clock_ns())

    table.on_membership_change = notify


    server = asyncio.create_task(transport.start())
    background = [
        asyncio.create_task(gossip.run()),
        asyncio.create_task(gossip.reprobe_run()),
        asyncio.create_task(_ticker(table, cfg.sweep_interval_s)),
        asyncio.create_task(detector.run()),
        asyncio.create_task(detector.watch()),
        asyncio.create_task(_hold_timer(notify, cfg.hold_ns)),
    ]
    if store is not None:
        background.append(
            asyncio.create_task(_evictor(store, max(1.0, cfg.T_s / 2)))
        )
    try:
        await server          # uvicorn сам ловит SIGTERM (docker stop)
    finally:
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)
        await transport.aclose()


if __name__ == "__main__":
    asyncio.run(main())
