from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from contextlib import contextmanager
from typing import Any, Optional, Callable

from ...transport import Transport, TransportError
from .membership_table import Status

log = logging.getLogger(__name__)
log_events = logging.getLogger("events")

GOSSIP_PATH = "/internal/gossip"
_STATUSES = {"alive", "suspect", "dead"}


def _status_str(value: Any) -> str:
    if isinstance(value, str):
        return value.lower()
    name = getattr(value, "name", None)
    return name.lower() if name else str(value).lower()


def _to_wire(entry: Any) -> dict:
    '''запись таблицы -> wire-формат, локальных времён здесь нет намеренно'''
    get = entry.get if isinstance(entry, dict) else lambda k, d=None: getattr(entry, k, d)
    return {
        "node_id": get("node_id"),
        "addr": get("addr", ""),
        "status": _status_str(get("status")),
        "incarnation": int(get("incarnation", 0)),
        "ready": bool(get("ready", False)),
    }


def _normalize(raw: Any) -> list[dict]:
    '''входящий table -> список валидных dict, мусор молча отбрасываем'''
    if not isinstance(raw, list):
        return []
    out: list[dict] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        node_id = item.get("node_id")
        status = _status_str(item.get("status", ""))
        if not isinstance(node_id, str) or status not in _STATUSES:
            continue
        try:
            incarnation = int(item.get("incarnation", 0))
        except (TypeError, ValueError):
            continue
        out.append(
            {
                "node_id": node_id,
                "addr": item.get("addr", ""),
                "status": status,
                "incarnation": incarnation,
                "ready": bool(item.get("ready", False)),
            }
        )
    return out


class GossipService:
    def __init__(
        self,
        table,
        transport: Transport,
        *,
        self_id: str,
        nodes: dict[str, str],          # node_id -> addr, из конфига (статический состав)
        distributor_addr: Optional[str] = None,
        g_s: float = 0.5,               # период рассылки
        f: int = 2,                     # число случайных адресатов узлов
        gossip_timeout_s: float = 0.5,
        t_reprobe_s: float = 5.0,       # понадобится на этапе 2
        generation: int = 0,
        clock_ns: Optional[Callable[[], int]] = None,
    ) -> None:
        self._table = table
        self._transport = transport
        self._self_id = self_id
        self._nodes = nodes
        self._distributor = distributor_addr
        self._g = g_s
        self._f = f
        self._timeout = gossip_timeout_s
        self._t_reprobe = t_reprobe_s
        self._reprobe_cursor = 0        # этап 2
        self._generation = generation
        self._clock = clock_ns or time.monotonic_ns
        self._last_issued_ns = -1

    # --- приём вызывается транспортом на POST /internal/gossip ---

    async def on_gossip(self, payload: dict) -> dict:
        """Принимаем gossip даже от узлов, которые считаем мёртвыми."""
        remote = _normalize(payload.get("table"))
        if remote:
            self._table.merge(remote)
        else:
            log.debug("gossip from %s: пустая/невалидная таблица", payload.get("sender"))
        return {"table": self._snapshot()}

    # --- периодическая рассылка ---

    async def run(self) -> None:
        '''Бесконечный цикл раз в g работает и когда мы сами Suspect'''
        while True:
            started_ns = self._clock()
            try:
                await self._round()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("gossip round failed")
            elapsed_s = (self._clock() - started_ns) / 1_000_000_000
            await asyncio.sleep(max(0.0, self._g - elapsed_s))

    async def _round(self) -> None:
        await self._broadcast(self._pick_targets())

    async def _broadcast(self, targets: list[str]) -> None:
        version = self.make_version() if self._distributor else None
        snapshot = self._snapshot()
        if version is not None:
            await self._send_to_distributor(snapshot, version)
        await asyncio.gather(
            *(self._send_to_node(node_id, snapshot) for node_id in targets),
            return_exceptions=True,
        )

    def _pick_targets(self) -> list[str]:
        alive = [n for n in self._table.alive_ids() if n in self._nodes]
        if alive:
            return random.sample(alive, min(self._f, len(alive)))
        suspect = [n for n in self._table.suspect_ids() if n in self._nodes]
        if suspect:
            return [random.choice(suspect)]
        return []

    def _snapshot(self) -> list[dict]:
        return [_to_wire(entry) for entry in self._table.snapshot()]

    @contextmanager
    def _exchange(self, target: str):
        success = False
        started = self._clock()
        try:
            yield
            success = True
        finally:
            ended = self._clock()
            log_events.info(json.dumps({
                "event": "gossip_exchange", "source": self._self_id, "ts_ns": ended,
                "target": target, "started_at_ns": started, "success": success,
            }))

    async def _send_to_node(self, node_id: str, snapshot: list[dict]) -> None:
        payload = {"sender": self._self_id, "table": snapshot}
        try:
            with self._exchange(node_id):
                resp = await self._transport.post(
                    self._nodes[node_id], GOSSIP_PATH, payload, timeout_s=self._timeout,
                )
                remote = _normalize(resp.get("table"))
                if remote:
                    self._table.merge(remote)
        except TransportError as exc:
            log.debug("gossip to %s failed: %s", node_id, exc)

    async def _send_to_distributor(self, snapshot: list[dict], version: dict) -> None:
        payload = {"sender": self._self_id, "table": snapshot, "version": version}
        try:
            with self._exchange("distributor"):
                await self._transport.post(
                    self._distributor, GOSSIP_PATH, payload, timeout_s=self._timeout,
                )
        except TransportError as exc:
            log.debug("distributor unreachable: %s", exc)

    # --- этап 2 зависит от FailureDetector ---

    def _pick_reprobe_target(self) -> Optional[str]:
        ids = list(self._nodes)
        n = len(ids)
        for _ in range(n):
            nid = ids[self._reprobe_cursor % n]
            self._reprobe_cursor += 1
            if nid != self._self_id and self._table.status_of(nid) == Status.DEAD:
                return nid
        return None

    async def reprobe_run(self) -> None:
        while True:
            started_ns = self._clock()
            try:
                await self._reprobe_round()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("reprobe round failed")
            elapsed_s = (self._clock() - started_ns) / 1_000_000_000
            await asyncio.sleep(max(0.0, self._t_reprobe - elapsed_s))

    async def _reprobe_round(self) -> None:
        target = self._pick_reprobe_target()
        if target is None:
            return                      # Dead нет — ничего не шлём
        snapshot = self._snapshot()
        # _send_to_node сливает ответ по правилам merge; при TransportError
        # статус не меняется (Dead остаётся Dead, без Suspect, без n/q)
        await self._send_to_node(target, snapshot)

    async def push_self(self) -> None:
        targets = [nid for nid in self._table.alive_ids() if nid in self._nodes]
        await self._broadcast(targets)

    def make_version(self) -> dict:
        now = self._clock()
        while now <= self._last_issued_ns:   # следующий фактический отсчёт, не в будущее
            now = self._clock()
        self._last_issued_ns = now
        return {"generation": self._generation, "issued_at_ns": now}
