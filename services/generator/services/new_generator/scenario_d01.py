"""D01. Измерение задержек на одном Linux-хосте."""

import asyncio
from time import monotonic_ns

from .framework import EventCollector, Scenario
from .framework.checkers import ActiveGroupChecker, MembershipChecker, QuotaChecker, RoutingChecker
from .framework.delay_checker import DelayChecker
from .generator import Generator
from .network_partition import NetworkPartition


class ScenarioD01(Scenario):
    def __init__(self, config: dict, collector: EventCollector, url: str, compose: tuple[str, ...]):
        self.nodes = set(config["nodes"])
        if self.nodes != {"n1", "n2", "n3", "n4"}:
            raise ValueError("D01 требует штатный стенд из четырёх узлов")
        self.compose = compose
        self.network = NetworkPartition(compose, self.nodes)
        self.members = MembershipChecker()
        self.active = ActiveGroupChecker()
        self.routing = RoutingChecker()
        self.quota = QuotaChecker()
        self.limit = config["L"]
        self.delays = DelayChecker()
        super().__init__(Generator(url, 0.02, self.on_result), collector,
                         [self.members, self.active, self.routing, self.quota, self.delays])

    def _stable(self) -> bool:
        return (self.members.consistent(self.nodes, "alive")
                and self.active.active == self.nodes == set(self.routing.routable_ids)
                and self.quota.matches_groups([self.nodes], self.limit))

    async def _node4(self, action: str) -> None:
        proc = await asyncio.create_subprocess_exec(*self.compose, action, "node4")
        try:
            async with asyncio.timeout(30):
                code = await proc.wait()
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        if code:
            raise RuntimeError(f"docker compose {action} node4: код {code}")

    async def check_scenario(self) -> None:
        print("[1/5] Стабильная работа")
        await self.wait_until(self._stable, 60)
        print("[INFO] Кластер готов, 3 пользователя, интервал 20 мс, наблюдение 15 с")
        stable = monotonic_ns()
        for user in ("1", "2", "3"):
            self.generator.start(user)
        await asyncio.sleep(15)

        print("[2/5] Остановка n4")
        others = self.nodes - {"n4"}
        incarnation = self.members.get_table("n4")["n4"][1]
        stopped = monotonic_ns()
        try:
            await self._node4("stop")
            await self.wait_until(
                lambda: set(self.routing.routable_ids) == others
                and all(self.members.get_table(n)["n4"][0] == "dead" for n in others), 60)
            print("[INFO] n4 исключён, три узла установили Dead")
        finally:
            restarted = monotonic_ns()
            await self._node4("start")

        print("[3/5] Восстановление n4")
        await self.wait_until(lambda: self._stable()
                              and self.members.get_table("n4")["n4"][1] > incarnation, 60)
        recovered = monotonic_ns()
        print("[INFO] Новая инкарнация n4 согласована, маршрутизация восстановлена")

        print("[4/5] Сетевое разделение")
        pairs = [{"n1", "n2"}, {"n3", "n4"}]
        try:
            # После start у n4 новые PID и сетевое пространство.
            await self.network.preflight()
        except (RuntimeError, OSError) as exc:
            print(f"[INFO] Этапы 4–5 недоступны: {exc}")
            active = None
        else:
            split = monotonic_ns()
            try:
                await self.network.partition(pairs)
                await self.wait_until(
                    lambda: self.members.consistent_groups(pairs) and self.active.active in pairs
                    and self.active.active == set(self.routing.routable_ids), 60)
                active = self.active.active.copy()
                print("[INFO] Активная группа", ", ".join(sorted(active)))
            finally:
                print("[5/5] Восстановление связности")
                restored = monotonic_ns()
                await self.network.restore()
            await self.wait_until(self._stable, 60)
            end = monotonic_ns()
            print("[INFO] Все четыре узла согласованы и доступны")

        await self.finish_observations()
        delays = self.delays
        sync = delays.sync("n4", "dead", others, stopped, restarted)
        sync += delays.sync("n4", "alive", self.nodes, restarted, recovered)
        route = delays.route("n4", others, stopped, restarted, stage=2)
        if active is not None:
            for pair in pairs:
                for target in self.nodes - pair:
                    sync += delays.sync(target, "dead", pair, split, restored)
            for target in sorted(self.nodes - active):
                route += delays.route(target, active, split, restored, stage=4)
            for target in self.nodes:
                sync += delays.sync(target, "alive", self.nodes, restored, end)

        print("=== Результаты измерений D01 ===")
        for name, samples in (("D_gossip", delays.gossip(stable, stopped)), ("D_sync", sync),
                              ("D_route", route), ("D_req", delays.request_delays(stable, stopped))):
            maximum = f"{max(samples) / 1e9:.9f} s" if samples else "N/A"
            print(f"{name:8} = {maximum} ({len(samples)} измерений)")
        print("[INFO] Измерения завершены" if active is not None
              else "[INFO] Частичные результаты только для этапов 1–3")
