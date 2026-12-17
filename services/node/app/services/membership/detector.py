from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from typing import Callable, Optional

from ...transport import Transport, TransportError
from .membership_table import MembershipTable, Status

log = logging.getLogger(__name__)


class FailureDetector:
    def __init__(self, table: MembershipTable, transport: Transport, gossip,
                 *, self_id: str, nodes: dict[str, str],
                 p_s: float = 1.0, t_ping_s: float = 0.5, k: int = 2,
                 T_susp_s: float = 3.0,
                 clock_ns: Optional[Callable[[], int]] = None,
                 watch_interval_s: float = 0.2) -> None:
        self._table = table
        self._transport = transport
        self._gossip = gossip
        self._self_id = self_id
        self._nodes = nodes
        self._p = p_s
        self._t_ping = t_ping_s
        self._k = k
        self._t_susp_ns = int(T_susp_s * 1_000_000_000)
        self._clock = clock_ns or time.monotonic_ns
        self._watch = watch_interval_s
        # nid -> (incarnation, deadline_ns)
        self._suspect_deadline: dict[str, tuple[int, int]] = {}

    async def run(self) -> None:
        while True:
            try:
                await self._round()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("swim round failed")
            await asyncio.sleep(self._p)

    async def watch(self) -> None:
        while True:
            await asyncio.sleep(self._watch)
            self.watch_once()

    def watch_once(self) -> None:
        self._table.check_pause()
        now = self._clock()
        for nid, (inc, deadline) in list(self._suspect_deadline.items()):
            cur_inc = self._table.incarnation_of(nid)
            status = self._table.status_of(nid)
            if status != Status.SUSPECT:
                self._suspect_deadline.pop(nid, None)   # опровергли/перебили
                continue
            if cur_inc != inc:
                self._suspect_deadline.pop(nid, None)
                self._suspect_deadline[nid] = (cur_inc, now + self._t_susp_ns)
                continue
            if now >= deadline:
                self._suspect_deadline.pop(nid, None)
                self._table.mark_dead(nid)

    async def _round(self) -> None:
        targets = self._table.not_dead_ids()
        if not targets:
            return
        target = random.choice(targets)
        inc_before = self._table.incarnation_of(target)
        if await self._ping(self._nodes[target]):
            return
        neighbors = [n for n in self._table.alive_ids()
                     if n != target and n in self._nodes]
        if neighbors:
            picks = random.sample(neighbors, min(self._k, len(neighbors)))
            results = await asyncio.gather(
                *[self._ping_req(n, target) for n in picks],
                return_exceptions=True,
            )
            if any(r is True for r in results):
                return
        if self._table.incarnation_of(target) != inc_before:
            return
        self._suspect(target)

    async def _ping(self, addr: str) -> bool:
        try:
            await self._transport.post(addr, "/internal/ping",
                                       {"sender": self._self_id},
                                       timeout_s=self._t_ping)
            return True
        except TransportError:
            return False

    async def _ping_req(self, neighbor: str, target: str) -> bool:
        try:
            resp = await self._transport.post(
                self._nodes[neighbor], "/internal/ping-req",
                {"sender": self._self_id, "target": target,
                 "target_addr": self._nodes[target]},
                timeout_s=self._t_ping * 2,
            )
            return bool(resp.get("ack"))
        except TransportError:
            return False

    def _suspect(self, nid: str) -> None:
        inc = self._table.incarnation_of(nid)
        status = self._table.status_of(nid)
        if status == Status.DEAD:
            return
        if status == Status.ALIVE:
            self._table.mark_suspect(nid)
            self._suspect_deadline[nid] = (inc, self._clock() + self._t_susp_ns)
            return
        prev = self._suspect_deadline.get(nid)
        if prev is None or prev[0] != inc:
            self._suspect_deadline[nid] = (inc, self._clock() + self._t_susp_ns)

    def refute(self, observed_inc: int) -> None:
        if self._table.refute_self(observed_inc):
            self._suspect_deadline.pop(self._self_id, None)
            try:
                asyncio.get_running_loop().create_task(self._gossip.push_self())
            except RuntimeError:
                pass

    def reset_after_pause(self) -> None:
        self._suspect_deadline.clear()

    async def on_ping(self, raw: bytes, headers: dict):
        return {"sender": self._self_id,
                "incarnation": self._table.self_incarnation(),
                "status": "alive"}

    async def on_ping_req(self, raw: bytes, headers: dict):
        try:
            payload = json.loads(raw)
        except ValueError:
            return 400, {"error": "invalid json"}
        target = payload.get("target")
        addr = payload.get("target_addr") or self._nodes.get(target)
        if not target or not addr:
            return 400, {"error": "bad target"}
        return {"ack": await self._ping(addr), "target": target}