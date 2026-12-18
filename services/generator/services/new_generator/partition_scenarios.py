"""Network split scenarios. All timestamps below come from the service logs."""

from abc import abstractmethod

from .framework import Event, EventCollector, Scenario
from .framework.checkers import (
    ActiveGroupChecker, LimitChecker, MembershipChecker, QuarantineChecker,
    QuotaChecker, RoutingChecker, check_group_hold,
)
from .generator import Generator, RequestResult
from .network_partition import NetworkPartition


def _group(nodes: set[str]) -> str:
    return "{" + ", ".join(sorted(nodes)) + "}"


def check_continuity(history: list[Event]) -> None:
    reference = set()
    for event in history:
        group = set(event["active_group"])
        if group:
            if reference and reference.isdisjoint(group):
                raise AssertionError(f"Нарушена преемственность: {reference} -> {group}")
            reference = group


def check_quarantines(routing: RoutingChecker, quarantine: QuarantineChecker) -> None:
    # Arbiter logs quarantine changes immediately before publishing the group.
    group, waiting, added, removed = set(), set(), set(), set()
    for event in routing.timeline:
        kind = event["event"]
        if kind == "quarantine_started":
            node = event["node_id"]
            if node in group or node in waiting:
                raise AssertionError(f"{node}: перезапуск карантина без выхода из группы")
            waiting.add(node)
            added.add(node)
        elif kind == "quarantine_ended":
            node = event["node_id"]
            waiting.remove(node)
            if event["reason"] == "removed":
                removed.add(node)
        elif kind == "active_group_changed":
            new = set(event["active_group"])
            if added != new - group or not removed <= group - new or not waiting <= new:
                raise AssertionError(f"Несогласованный карантин при {group} -> {new}: "
                                     f"добавлены {added}, отменены {removed}, ожидают {waiting}")
            group = new
            added.clear()
            removed.clear()
        elif kind == "forward_attempt" and event["node_id"] in waiting:
            raise AssertionError(f"Пересылка во время карантина: {event}")
    if waiting or added or removed:
        raise AssertionError("После стабилизации остались незавершённые изменения карантина")
    for node, periods in quarantine.history.items():
        for period in periods:
            if period.end_ns is None:
                raise AssertionError(f"Не завершён карантин {node}")
            routing.check_no_attempts(node, period.start_ns, period.end_ns)


class NetworkPartitionScenario(Scenario):
    user = "1"
    title: str

    def __init__(self, config: dict, collector: EventCollector, url: str, compose: tuple[str, ...]):
        self.nodes = set(config["nodes"])
        if self.nodes != {"n1", "n2", "n3", "n4"} or config["n0"] != 4:
            raise ValueError("Т05 и Т06 требуют четыре штатных узла")
        self.network = NetworkPartition(compose, self.nodes)
        self.limit = config["L"]
        self.hold = config["T"] + config["T_grace"]
        self.members = MembershipChecker(verbose=True)
        self.quota = QuotaChecker(verbose=True)
        self.active = ActiveGroupChecker(verbose=True)
        self.routing = RoutingChecker(show_changes=True)
        self.quarantine = QuarantineChecker(self.hold, verbose=True)
        self.limits = LimitChecker(self.limit, config["T"])
        self.stages: list[set[str]] = []
        self.successes: set[str] = set()
        self.admissions: list[Event] = []
        self.reported: set[tuple[str, int]] = set()
        super().__init__(Generator(url, 0.02, self.on_result), collector,
                         [self.members, self.quota, self.active, self.routing, self.quarantine, self.limits])

    def process_result(self, result: RequestResult) -> None:
        if self.routing.verbose:
            print(f"[RECV] user={result.user_id} request={result.request_id} status={result.status}")
        if result.user_id == self.user and result.status == 200:
            self.successes.add(result.request_id)

    def process_event(self, event: Event) -> None:
        super().process_event(event)
        if event["event"] == "admission" and event["user_id"] == self.user:
            self.admissions.append(event)

    def _stable(self, groups: list[set[str]], eligible: list[set[str]]) -> bool:
        return (self.active.active in eligible and set(self.routing.routable_ids) == self.active.active
                and not self.quarantine.current and self.members.consistent_groups(groups)
                and self.quota.matches_groups(groups, self.limit))

    def _check_history(self) -> None:
        if any(len(self.members.inits[n]) != 1 for n in self.nodes):
            raise AssertionError("Неожиданный перезапуск узла или отсутствует init")
        check_continuity(self.active.history)
        self.routing.check_attempts()
        check_quarantines(self.routing, self.quarantine)
        for node, changes in self.quota.history.items():
            for previous, change in zip(changes, changes[1:]):
                if change["q"] <= previous["q"]:
                    continue
                times = check_group_hold(self.members, node, self.nodes, change, self.hold)
                key = node, change["ts_ns"]
                if key not in self.reported:
                    values = ", ".join(f"{n}={elapsed:.6f} s" for n, elapsed in times.items())
                    print(f"[PASS] {node}: n={change['n']}, T_hold {values}")
                    self.reported.add(key)

    async def _wait(self, condition, message: str, timeout: float = 60) -> None:
        try:
            await self.wait_until(condition, timeout)
        except TimeoutError as error:
            raise TimeoutError(f"{message} за {timeout} с. Группа={self.active.active}, "
                               f"маршруты={self.routing.routable_ids}, квоты={self.quota.quotas}") from error

    async def _stage(self, groups: list[set[str]], eligible: list[set[str]]) -> set[str]:
        print("[NETWORK]", " | ".join(map(_group, groups)))
        if len(groups) == 1:
            await self.network.restore()
        else:
            await self.network.partition(groups)
        await self._wait(lambda: self._stable(groups, eligible), "Нет устойчивого состояния")
        selected = self.active.active.copy()
        self._check_history()
        # Require new admissions after stability, with a matching client success.
        offset = len(self.admissions)
        boundary = max(self.routing.history[-1]["ts_ns"], self.active.history[-1]["ts_ns"],
                       *(events[-1]["ts_ns"] for events in self.quota.history.values()),
                       *(changes[-1].ts_ns for changes in self.members.history.values() if changes))

        def served() -> bool:
            successful = {e["source"] for e in self.admissions[offset:]
                          if e["ts_ns"] >= boundary and e["request_id"] in self.successes}
            return self._stable(groups, [selected]) and selected <= successful

        await self._wait(served, "Не все участники активной группы обслужили запросы", 20)
        self._check_history()
        self.stages.append(selected)
        print("[PASS] Устойчивое состояние, обслуживание подтверждено")
        print("[ACTIVE_GROUP]", _group(selected))
        print("[ROUTING]", ", ".join(self.routing.routable_ids))
        print("[QUOTA]", ", ".join(f"{n}={self.quota.quotas[n][1]}" for n in sorted(self.nodes)))
        print("[PASS] Пересылок в неактивную группу не было")
        return selected

    def _check_final_history(self) -> None:
        self._check_history()

    @abstractmethod
    async def _split(self) -> None:
        """Exercise scenario-specific intermediate topologies."""

    async def check_scenario(self) -> None:
        print(f"=== {self.title} ===")
        await self.network.preflight()
        full = [self.nodes]
        await self._wait(lambda: self._stable(full, full), "Кластер не стабилизировался")
        self._check_history()
        self.stages.append(self.active.active.copy())
        self.generator.start(self.user)
        await self._wait(lambda: self.limits.get_max(self.user) == self.limit, "Лимит не достигнут", 20)
        print(f"[PASS] Кластер стабилизирован, достигнут лимит {self.limit}")
        try:
            await self._split()
            print("Полное восстановление связности")
            await self._stage(full, full)
        finally:
            await self.network.restore()
        await self.finish_observations()
        self._check_final_history()
        if not self._stable(full, full):
            raise AssertionError("После дочитывания журналов полная связность не подтверждена")
        print("=== Результаты ===")
        print(" -> ".join(map(_group, self.stages)))
        print(f"Максимум допусков за T: {self.limits.get_max(self.user)}/{self.limit}")
        print("[PASS] Преемственность соблюдена\n[PASS] Выдержки соблюдены\n[PASS] Глобальный лимит соблюдён")


class ScenarioT05(NetworkPartitionScenario):
    title = "T05. Разделение на две пары и восстановление"

    async def _split(self) -> None:
        pairs = [{"n1", "n2"}, {"n3", "n4"}]
        await self._stage(pairs, pairs)


class ScenarioT06(NetworkPartitionScenario):
    title = "T06. Дробление и миграция активной группы"

    async def _split(self) -> None:
        pairs = [{"n1", "n2"}, {"n3", "n4"}]
        pair = await self._stage(pairs, pairs)
        inactive = self.nodes - pair
        singles = [{n} for n in sorted(pair)]
        chosen = await self._stage([*singles, inactive], singles)
        triple = chosen | inactive
        isolated = pair - chosen
        offset = len(self.routing.history)
        attempts = len(self.routing.attempts)
        self.retained, = chosen
        history = self.quarantine.history
        before = {node: len(history[node]) for node in triple}
        self.routing.verbose = True
        try:
            await self._stage([triple, isolated], [triple])
        finally:
            self.routing.verbose = False
        for change in self.routing.history[offset:]:
            if not chosen <= set(change["routable_ids"]):
                raise AssertionError(f"Потеря маршрутизации через {chosen} при расширении группы")
        if any(e["node_id"] in isolated for e in self.routing.attempts[attempts:]):
            raise AssertionError(f"Пересылка изолированному узлу {isolated}")

        if len(history[self.retained]) != before[self.retained]:
            raise AssertionError(f"Повторный карантин {self.retained} при расширении группы")
        # Freeze only stage 3 intervals. Late admissions are matched by event
        # time, independently of when their log lines and responses arrive.
        self.windows: list[tuple[int, int]] = []
        for node in sorted(inactive):
            periods = history[node][before[node]:]
            if not periods or periods[-1].reason != "expired":
                raise AssertionError(f"{node}: не подтверждён карантин при присоединении к тройке")
            for period in periods:
                if period.end_ns is None:
                    raise AssertionError(f"{node}: карантин ещё не завершён")
                self.windows.append((period.start_ns, period.end_ns))
        self.stage_count = self._successful_admissions()
        if self.stage_count:
            self._report_availability(self.stage_count)
        else:
            print(f"[AVAILABILITY] {self.retained}: ожидаем дочитывания событий и ответов")
        print(f"[PASS] Повторного карантина {self.retained} не было")

    def _successful_admissions(self) -> int:
        # Overlapping quarantines must not double-count an admission.
        return sum(
            1 for event in self.admissions
            if event["source"] == self.retained and event["request_id"] in self.successes
            and any(start <= event["ts_ns"] < end for start, end in self.windows)
        )

    def _report_availability(self, count: int) -> None:
        print(f"[AVAILABILITY] {self.retained}: {count} успешных допусков во время карантина новых участников")
        print("[PASS] Сохраняющийся узел продолжал обслуживать запросы")

    def _check_final_history(self) -> None:
        super()._check_final_history()
        count = self._successful_admissions()
        if not count:
            raise AssertionError(
                f"Т06, этап 3: у {self.retained} нет допусков с HTTP 200 во время "
                f"карантина новых участников, интервалы [начало, конец) в нс: {self.windows}"
            )
        if count != self.stage_count:
            self._report_availability(count)
