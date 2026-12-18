"""Т08. Потеря ответа после допуска реальным узлом."""

import asyncio
import json
import logging
import os
import sys
from contextlib import redirect_stdout
from functools import partial
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import httpx

from services.distributor.app.clients.client_handler import ClientHandler
from services.distributor.app.clients.gossip_receiver import GossipReceiver
from services.distributor.app.config import Config
from services.distributor.app.main import app
from services.distributor.app.services.arbiter import Arbiter
from services.distributor.app.services.node_registry import NodeRegistry
from services.distributor.app.services.round_robin_balancer import RoundRobinBalancer
from services.distributor.app.services.upstream_client import UpstreamClient
from services.node.app.config import NodeConfig
from services.node.app.handler import NodeHandler
from services.node.app.services.membership.gossip import GossipService
from services.node.app.services.membership.membership_table import MembershipTable

CONFIG = Path(__file__).resolve().parents[1] / "config" / "cluster.json"
NS = 1_000_000_000
USER = "1"


def check(condition, message):
    if not condition:
        raise AssertionError(message)


class Clock:
    now = NS

    def ns(self):
        return self.now

    def seconds(self):
        return self.now / NS


class LocalTransport:
    """Доставляет gossip в ASGI и отвечает за целевой сервис."""

    def __init__(self, client, node):
        self.client = client
        self.node = node
        self.last_body = None

    async def post(self, addr, path, payload, *, timeout_s):
        response = await self.client.post(addr + path, json=payload)
        response.raise_for_status()
        return response.json()

    async def post_raw(self, addr, path, raw, *, timeout_s, headers):
        check(path == "/handle", f"Неожиданный путь цели {path}")
        self.last_body = f"{self.node}:{headers['X-Request-Id']}:".encode() + raw
        return 200, self.last_body, "text/plain"


class Trial:
    def __init__(self):
        self.config = Config.from_file(CONFIG)
        check((self.config.n0, self.config.r_max) == (4, 2), "Требуются n0=4 и R_max=2")
        self.clock = Clock()
        self.registry = NodeRegistry()
        self.arbiter = Arbiter(self.config, self.registry, self.clock.seconds)
        self.events = StringIO()
        self.distributor_events = StringIO()
        self.show = partial(print, file=sys.stdout)
        self.handlers = {}
        self.targets = {}
        self.stores = {}
        self.admissions = []

    async def prepare(self, client):
        from services.node.app.main import build_limiter

        gossip = {}
        tables = {}
        configs = {}
        for generation, node in enumerate(self.config.nodes, 1):
            with patch.dict(os.environ, NODE_ID=node):
                cfg = NodeConfig.load(str(CONFIG))
            configs[node] = cfg
            table = MembershipTable(
                self_id=node, nodes=cfg.nodes, clock_ns=self.clock.ns,
                wall_ms=lambda: 1, protect_s=cfg.T_s,
            )
            table.init_from_config()
            tables[node] = table
            limiter, self.stores[node], observer = build_limiter(cfg, table, generation)
            transport = self.targets[node] = LocalTransport(client, node)
            self.handlers[node] = NodeHandler(
                table, limiter, transport, observer=observer, self_id=node,
                target_addr=cfg.target_addr, handle_timeout_s=cfg.t_handle_s,
            )
            gossip[node] = GossipService(
                table, transport, self_id=node, nodes=cfg.nodes, generation=generation,
                distributor_addr=cfg.distributor_addr, clock_ns=self.clock.ns,
            )

        # Согласуем таблицы до первой отправки распределителю.
        initial = [{"node_id": n, "addr": addr, "status": "alive", "incarnation": 1}
                   for n, addr in self.config.nodes.items()]
        for service in gossip.values():
            await service.on_gossip({"table": initial})

        end = self.clock.now + int(self.config.t_start * NS)
        step = int(min(cfg.g_s for cfg in configs.values()) * NS)
        while True:
            for node, service in gossip.items():
                self.clock.now += 1  # У каждого снимка своя метка.
                await service._broadcast([])  # Только распределителю.
                version = self.registry.get_version(node)
                check(version and version.issued_at_ns == self.clock.now, f"{node}: gossip не принят")
            if self.clock.now >= end:
                break
            self.clock.now += step

        nodes = sorted(tables)
        fresh = self.registry.all_fresh(self.clock.seconds(), self.config.t_view)
        check(sorted(fresh) == nodes, f"Неполный набор свежих таблиц {sorted(fresh)}")
        for generation, node in enumerate(self.config.nodes, 1):
            version = self.registry.get_version(node)
            check(version.generation == generation and
                  0 <= self.clock.now - version.issued_at_ns < configs[node].tau_ns,
                  f"{node}: недействительная версия {version}")
            check(tables[node].self_ready(), f"{node}: ещё действует защитная выдержка")
        routes = self.arbiter.get_routable_ids()
        check(routes == nodes, f"После карантина доступны только {routes}")
        self.show("[ROUTING] " + ", ".join(routes))

    def verify_windows(self):
        for node, store in self.stores.items():
            expected = [e["ts_ns"] for e in self.admissions if e["source"] == node]
            actual = list(store.windows.get(USER, ()))
            check(actual == expected, f"{node}: окно {actual}, ожидалось {expected}")

    async def forward(self, request):
        self.clock.now += 1_000_000
        node = self.urls[request.url]
        check(request.method == "POST", f"Неожиданный метод {request.method}")
        check(node not in self.attempts, f"Повторный выбор {node}")
        self.attempts.append(node)
        attempt = len(self.attempts)
        self.show(f"[FORWARD] attempt={attempt} node={node}")
        version = self.registry.get_version(node)
        expected = {
            "x-user-id": USER, "x-request-id": self.request_id,
            "x-node-generation": str(version.generation),
            "x-node-issued-at-ns": str(version.issued_at_ns),
        }
        for key, value in expected.items():
            check(request.headers.get(key) == value, f"{node}: неверный {key}, ожидалось {value}")
        check(request.content == self.body, f"{node}: изменилось тело запроса")

        offset = self.events.tell()
        self.targets[node].last_body = None
        result = await self.handlers[node].handle(request.content, dict(request.headers))
        check(result[0] == 200, f"{node}: обработка завершилась ответом {result!r}")
        status, body, content_type = result
        records = [json.loads(line) for line in self.events.getvalue()[offset:].splitlines()]
        admissions = [e for e in records if e["event"] == "admission"]
        check(len(admissions) == 1, f"{node}: ожидался один admission, получено {admissions}")
        event = admissions[0]
        check((event["source"], event["user_id"], event["request_id"], event["ts_ns"]) ==
              (node, USER, self.request_id, self.clock.now), f"Неверный допуск {event}")
        self.admissions.append(event)
        self.verify_windows()
        self.show(f"[ADMISSION] node={event['source']} request={event['request_id']}")
        check(body == self.targets[node].last_body and body, f"{node}: потеряно тело ответа цели")
        if self.lose_all or attempt == 1:
            self.show(f"[NETWORK] Ответ {node} потерян")
            raise httpx.ReadTimeout("Потеря ответа после допуска", request=request)
        self.delivered = body
        self.show(f"[NETWORK] Ответ {node} доставлен")
        return httpx.Response(status, content=body, headers={"Content-Type": content_type})

    async def stage(self, client, request_id, *, lose_all):
        self.request_id = request_id
        self.lose_all = lose_all
        self.body = f"request-{request_id}".encode()
        self.attempts = []
        self.delivered = None
        offset = self.distributor_events.tell()
        before = len(self.admissions)
        self.show(f"[CLIENT] user={USER} request={request_id}")
        response = await client.post("/v1/check", content=self.body, headers={
            "X-User-Id": USER, "X-Request-Id": request_id, "Content-Type": "text/plain",
        })
        records = [json.loads(line) for line in self.distributor_events.getvalue()[offset:].splitlines()]
        attempts = [(e["attempt"], e["node_id"], e["user_id"], e["request_id"])
                    for e in records if e["event"] == "forward_attempt"]
        check(attempts == [(i, n, USER, request_id) for i, n in enumerate(self.attempts, 1)],
              f"Журнал пересылок {attempts} расходится с HTTP-попытками {self.attempts}")
        count = len(self.admissions) - before
        self.show(f"[CLIENT] status={response.status_code}")
        self.show(f"Фактические допуски: {count}")
        expected = self.config.r_max + 1 if lose_all else 2
        check(len(self.attempts) == count == expected,
              f"Ожидалось {expected} попыток и допусков, узлы {self.attempts}, допусков {count}")
        self.verify_windows()
        if lose_all:
            check(response.status_code == 503, "После потери всех ответов ожидался HTTP 503")
            self.show("[PASS] Лимит попыток соблюдён, повторного выбора узла не было")
            self.show("[PASS] Все допуски обоих этапов сохранены, клиент получил HTTP 503")
        else:
            check(response.status_code == 200 and response.content == self.delivered,
                  f"Ожидался HTTP 200 с телом {self.delivered!r}, получено {response.content!r}")
            self.show("[PASS] Повторная пересылка выполнена на другом узле, первый допуск сохранён")
            self.show(f"[PASS] Клиент получил HTTP 200 и тело {response.content!r}")

    async def run(self):
        self.urls = {
            httpx.URL(addr + "/internal/check"): n for n, addr in self.config.nodes.items()
        }
        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(self.forward)) as upstream,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://distributor") as client,
        ):
            app.state.gossip_receiver = GossipReceiver(
                self.config, self.registry, self.arbiter, self.clock.seconds
            )
            app.state.client_handler = ClientHandler(
                self.config, self.arbiter, self.registry, RoundRobinBalancer(),
                UpstreamClient(upstream, self.config.t_req),
            )
            await self.prepare(client)
            self.show("\n[1/2] Потеря первого ответа")
            await self.stage(client, "101", lose_all=False)
            self.show("\n[2/2] Потеря всех ответов")
            await self.stage(client, "102", lose_all=True)


def main():
    logging.basicConfig(level=logging.WARNING)
    from services.node.app import main as node_main

    trial = Trial()
    print("=== T08. Потеря ответа и повторная пересылка ===")
    # Отделяем JSONL обоих сервисов от демонстрационного вывода.
    with (
        patch.object(node_main, "clock_ns", trial.clock.ns),
        patch.object(node_main.log_events, "handlers", [logging.StreamHandler(trial.events)]),
        redirect_stdout(trial.distributor_events),
    ):
        asyncio.run(trial.run())


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit(f"[FAIL] T08: {type(exc).__name__}: {exc}") from exc
    print("[PASS] T08")
