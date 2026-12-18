"""Т07. Управляемая доставка конфликтующих снимков через GossipService."""

import asyncio
from contextlib import aclosing

from services.node.app.services.membership.gossip import GossipService
from services.node.app.services.membership.membership_table import MembershipTable
from services.node.app.transport import Transport

NODES = {node: f"http://{node}:8080" for node in ("n1", "n2", "n3")}
ALIVE = ("Alive", 10)
SUSPECT = ("Suspect", 10)
DEAD = ("Dead", 10)
RECOVERED = ("Alive", 11)


def state(table):
    # Между узлами сравниваем только распространяемые статусы и инкарнации.
    return {e.node_id: (e.status.name.title(), e.incarnation) for e in table.snapshot()}


async def run(transport):
    print("=== T07. Ненадёжная доставка и конфликтующие обновления ===")
    now_ns = 0
    tables = {}
    receivers = {}
    for node in ("n1", "n2"):
        table = MembershipTable(self_id=node, nodes=NODES, clock_ns=lambda: now_ns, wall_ms=lambda: 1)
        table.init_from_config()
        tables[node] = table
        receivers[node] = GossipService(table, transport, self_id=node, nodes=NODES)

    async def deliver(receiver, record, expected):
        nonlocal now_ns
        now_ns += 100_000_000
        table = tables[receiver]
        before = table.snapshot()
        unchanged = state(table)["n3"] == expected
        status, incarnation = record
        print(f"[DELIVER] receiver={receiver} node=n3 status={status} incarnation={incarnation}")
        await receivers[receiver].on_gossip({
            "sender": "n2" if receiver == "n1" else "n1",
            "table": [
                {"node_id": node, "addr": addr, "status": status.lower() if node == "n3" else "alive",
                 "incarnation": incarnation if node == "n3" else 1, "ready": True}
                for node, addr in NODES.items()
            ],
        })
        actual = state(table)
        result, inc = actual["n3"]
        print(f"[STATE] {receiver}: n3 = {result}, incarnation={inc}")
        if actual != {"n1": ("Alive", 1), "n2": ("Alive", 1), "n3": expected}:
            raise AssertionError(f"{receiver}: ожидалось n3={expected}, получено {actual}")
        # В пределах одного получателя проверяем также локальное время Dead.
        if unchanged and table.snapshot() != before:
            raise AssertionError(f"{receiver}: повторная или устаревшая запись изменила таблицу")

    for node in tables:
        await deliver(node, ALIVE, ALIVE)
    await deliver("n1", SUSPECT, SUSPECT)
    await deliver("n1", DEAD, DEAD)
    for record in (ALIVE, SUSPECT, DEAD):
        await deliver("n1", record, DEAD)
    for record in (DEAD, SUSPECT, ALIVE):
        await deliver("n2", record, DEAD)
    print("[PASS] При равной инкарнации побеждает больший ранг статуса")

    await deliver("n1", RECOVERED, RECOVERED)
    print("[DROP] receiver=n2 node=n3 status=Alive incarnation=11")
    if state(tables["n2"])["n3"] != DEAD or state(tables["n1"])["n3"] != RECOVERED:
        raise AssertionError("После пропуска ожидались Alive/11 у n1 и Dead/10 у n2")
    print("[PASS] После пропуска таблицы временно расходятся")
    await deliver("n2", RECOVERED, RECOVERED)
    print("[PASS] Большая инкарнация имеет приоритет")
    for record in (DEAD, RECOVERED):
        for node in tables:
            await deliver(node, record, RECOVERED)
    print("[PASS] Запоздавшие записи и дубликаты не изменяют состояние")
    for node, table in tables.items():
        entries = [f"{peer}={status}/{inc}" for peer, (status, inc) in sorted(state(table).items())]
        print(f"[TABLE] {node}: " + ", ".join(entries))
    if state(tables["n1"]) != state(tables["n2"]):
        raise AssertionError("Итоговые таблицы расходятся")
    print("[PASS] Таблицы согласованы")


async def main():
    async with aclosing(Transport()) as transport:
        await run(transport)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        raise SystemExit(f"[FAIL] T07: {type(exc).__name__}: {exc}") from exc
    print("[PASS] T07")
