"""Stop/restart and pause/resume under continuous load."""

import asyncio
from abc import abstractmethod

from .framework import Event, EventCollector, Scenario
from .framework.checkers import (
    LimitChecker, MembershipChecker, QuarantineChecker, QuotaChecker, RoutingChecker, check_hold,
)
from .generator import Generator, RequestResult


class NodeFailureScenario(Scenario):
    target = "n4"
    title: str
    fail_action: str
    recover_action: str

    def __init__(self, config: dict, collector: EventCollector, url: str, compose: tuple[str, ...],
                 users_count: int = 3):
        if type(users_count) is not int or users_count < 1:
            raise ValueError("users_count должен быть положительным целым числом")
        self.users = tuple(str(i) for i in range(1, users_count + 1))
        self.compose = compose
        self.nodes = set(config["nodes"])
        self.others = self.nodes - {self.target}
        if config["n0"] != 4 or len(self.nodes) != 4 or self.target not in self.nodes:
            raise ValueError("Требуется штатная конфигурация четырёх узлов с n4")
        self.limit = config["L"]
        self.q = self.limit // len(self.nodes)
        self.raised = self.limit // len(self.others)
        self.hold = config["T"] + config["T_grace"]
        self.membership = MembershipChecker(verbose=True)
        self.quota = QuotaChecker(verbose=True)
        self.routing = RoutingChecker(show_changes=True)
        self.quarantine = QuarantineChecker(self.hold, verbose=True)
        self.limits = LimitChecker(self.limit, config["T"])
        self.successes: set[tuple[str, str]] = set()
        self.admissions: list[Event] = []
        super().__init__(Generator(url, 0.02, self.on_result), collector,
                         [self.membership, self.quota, self.routing, self.quarantine, self.limits])

    def process_result(self, result: RequestResult) -> None:
        if result.user_id in self.users and result.status == 200:
            self.successes.add((result.user_id, result.request_id))

    def process_event(self, event: Event) -> None:
        super().process_event(event)
        if event["event"] == "admission" and event["user_id"] in self.users:
            self.admissions.append(event)

    def _served(self, nodes: set[str], since_ns: int) -> bool:
        pending = set(self.users)
        for e in reversed(self.admissions):
            if (e["source"] in nodes and e["ts_ns"] >= since_ns
                    and (e["user_id"], e["request_id"]) in self.successes):
                pending.discard(e["user_id"])
                if not pending:
                    return True
        return False

    def _consistent(self) -> bool:
        return (self.membership.consistent(self.nodes, "alive")
                and self.quota.matches(self.nodes, len(self.nodes), self.q))

    def _ready(self) -> bool:
        return (self._consistent() and set(self.routing.routable_ids) == self.nodes
                and not self.quarantine.current
                and all(self.quarantine.history[n] and self.quarantine.history[n][-1].reason == "expired"
                        for n in self.nodes))

    def _failed(self) -> bool:
        return (set(self.routing.routable_ids) == self.others
                and all(self.membership.get_table(n)[self.target][0] == "dead" for n in self.others))

    def _recovered(self) -> bool:
        return (self._consistent()
                and self.membership.get_table(self.target)[self.target][1] > self.initial_incarnation
                and len(self.quarantine.history[self.target]) > self.initial_periods)

    async def _wait(self, condition, description: str, timeout: float = 30) -> None:
        try:
            await self.wait_until(condition, timeout)
        except TimeoutError as error:
            raise TimeoutError(f"За {timeout} с не подтверждено: {description}. "
                               f"Маршруты={self.routing.routable_ids}, квоты={self.quota.quotas}") from error

    async def _action(self, action: str) -> None:
        proc = await asyncio.create_subprocess_exec(*self.compose, action, "node4")
        try:
            async with asyncio.timeout(30):
                code = await proc.wait()
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        if code:
            raise RuntimeError(f"docker compose {action} node4 завершился с кодом {code}")

    @abstractmethod
    def _check_process(self) -> None:
        """Check the target's lifecycle against its initial generation."""

    def _check_holds(self, report: bool = False) -> int:
        latest = 0
        for node in sorted(self.others):
            changes = self.quota.history[node][self.quota_offsets[node]:]
            increases = [e for e in changes if e["event"] == "quota_changed" and e["q"] > self.q]
            if not increases:
                raise AssertionError(f"{node}: нет события повышения квоты")
            for event in increases:
                ts = event["ts_ns"]
                duration = check_hold(self.membership, node, self.target, ts, self.hold)
                latest = max(latest, ts)
                if report:
                    print(f"[PASS] {node}: T_hold = {duration:.6f} s")
        return latest

    def _check_quarantines(self) -> None:
        for node, periods in self.quarantine.history.items():
            for period in periods:
                if period.end_ns is None:
                    raise AssertionError(f"{node}: карантин ещё не завершён")
                self.routing.check_no_attempts(node, period.start_ns, period.end_ns)

    async def check_scenario(self) -> None:
        print(f"=== {self.title} ===")
        await self._wait(self._ready, "стабилизация", 60)
        print("[PASS] Кластер стабилизирован")
        for user in self.users:
            self.generator.start(user)
        await self._wait(lambda: all(self.limits.get_max(u) == self.limit for u in self.users),
                         "насыщение лимита каждого пользователя")
        for user in self.users:
            print(f"[PASS] user={user} достигнут лимит {self.limits.get_max(user)}/{self.limit}")
        self.initial_incarnation = self.membership.get_table(self.target)[self.target][1]
        self.initial_generation = self.membership.generations[self.target]
        self.initial_inits = len(self.membership.inits[self.target])
        self.quota_offsets = {n: len(self.quota.history[n]) for n in self.others}

        print(f"[1/4] {self.fail_action} {self.target}")
        await self._action(self.fail_action)
        await self._wait(self._failed, "исключение из маршрутизации и Dead у всех соседей")
        excluded_at = self.routing.history[-1]["ts_ns"]
        await self._wait(lambda: self._served(self.others, excluded_at), "обслуживание после исключения")
        print("[PASS] Отказ обнаружен, оставшиеся узлы обслуживают запросы")

        print("[2/4] Ожидание повышения квот")
        await self._wait(lambda: all(self.quota.quotas[n] == (len(self.others), self.raised)
                                     for n in self.others), "повышение квот", self.hold + 20)
        raised_at = self._check_holds(report=True)
        await self._wait(lambda: self._served(self.others, raised_at), "обслуживание с повышенными квотами")
        if not self._failed():
            raise AssertionError("Состояние отказа изменилось до восстановления")
        self.dead_incarnation = max(self.membership.get_table(n)[self.target][1] for n in self.others)
        self.initial_periods = len(self.quarantine.history[self.target])

        print(f"[3/4] {self.recover_action} {self.target}")
        await self._action(self.recover_action)
        await self._wait(self._recovered, "согласование таблиц, возврат квот и новый карантин")
        self._check_process()
        print(f"[PASS] Поколение {self.initial_generation} → {self.membership.generations[self.target]}")

        print("[4/4] Ожидание завершения карантина")
        await self._wait(self._ready, "завершение карантина и маршрутизация", self.hold + 30)
        restored_at = self.routing.history[-1]["ts_ns"]
        await self._wait(lambda: self._served({self.target}, restored_at), "успешный запрос через n4")
        await self.finish_observations()
        if not self._ready() or not self._recovered():
            raise AssertionError("После дочитывания журналов кластер не согласован")
        self._check_process()
        self._check_holds()
        self._check_quarantines()
        self.routing.check_no_attempts(self.target, excluded_at, restored_at)
        print("[PASS] Таблицы согласованы, квоты и обслуживание восстановлены")
        print("[PASS] Пересылок во время карантина не было")
        print("=== Результаты ===")
        for user in self.users:
            print(f"user={user} максимум допусков за T: {self.limits.get_max(user)}/{self.limit}")
        print("[PASS] Глобальный лимит соблюдён")


class ScenarioT03(NodeFailureScenario):
    title = "T03. Остановка и перезапуск узла"
    fail_action, recover_action = "stop", "start"

    def _check_process(self) -> None:
        if (len(self.membership.inits[self.target]) != self.initial_inits + 1
                or self.membership.generations[self.target] <= self.initial_generation):
            raise AssertionError("После start ожидается один новый init с увеличенным поколением")


class ScenarioT04(NodeFailureScenario):
    title = "T04. Пауза и возобновление работы узла"
    fail_action, recover_action = "pause", "unpause"

    def _check_process(self) -> None:
        if (len(self.membership.inits[self.target]) != self.initial_inits
                or self.membership.generations[self.target] != self.initial_generation):
            raise AssertionError("Во время паузы n4 перезапустился")
        if self.membership.get_table(self.target)[self.target][1] <= self.dead_incarnation:
            raise AssertionError("n4 не опроверг Dead большей инкарнацией")
