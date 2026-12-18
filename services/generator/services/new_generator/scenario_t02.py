import asyncio
from collections import Counter

from .framework import EventCollector, Scenario
from .framework.checkers import LimitChecker, MembershipChecker, QuotaChecker, RoutingChecker
from .generator import Generator, RequestResult

A, B = "1", "2"


class ScenarioT02(Scenario):
    def __init__(self, config: dict, collector: EventCollector, url: str) -> None:
        self.nodes = set(config["nodes"])
        self.window = config["T"]
        self.limit = config["L"]
        if (len(self.nodes), config["n0"], self.limit, self.window) != (3, 3, 100, 5):
            raise ValueError("Для T02 нужны три узла, n0=3, L=100, T=5 с")
        self.q = self.limit // len(self.nodes)
        self.effective = self.q * len(self.nodes)
        self.membership = MembershipChecker()
        self.quota = QuotaChecker()
        self.routing = RoutingChecker(verbose=True)
        self.limits = LimitChecker(self.limit, self.window)
        self.responses = Counter()
        self.requests = {A: set(), B: set()}
        self.overlap = False
        self.independent = False
        self.stage = 0
        super().__init__(Generator(url, 0.02, self.on_result), collector,
                         [self.membership, self.quota, self.routing, self.limits])

    def process_result(self, result: RequestResult) -> None:
        user, status = result.user_id, result.status
        print(f"[RECV] user={user} request={result.request_id} status={status}")
        if status not in (200, 429):
            raise AssertionError(f"Этап {self.stage}, запрос {result.request_id}, ошибка {status}")
        self.responses[user, status] += 1
        self.requests[user].add(result.request_id)
        if self.stage == 2:
            if user == B and status == 200 and self.responses[A, 429]:
                self.overlap = True
            if user == A and status == 429 and self.overlap:
                self.independent = True

    def _ready(self) -> bool:
        return (self.routing.initialized and set(self.routing.routable_ids) == self.nodes
                and self.membership.consistent(self.nodes, "alive")
                and self.quota.matches(self.nodes, len(self.nodes), self.q))

    def _peak(self, user: str) -> Counter[str]:
        return self.limits.peak_by_node(user, self.requests[user])

    def _saturated(self, user: str) -> bool:
        return (self.responses[user, 429] > 0
                and self._peak(user) == dict.fromkeys(self.nodes, self.q))

    def _begin(self, stage: int, title: str) -> None:
        self.stage = stage
        self.responses.clear()
        print(f"\nЭтап {stage}. {title}")

    def _report(self, *users: str) -> None:
        for user in users:
            peak = self._peak(user)
            print(f"user={user} Q={peak.total()} узлы={dict(sorted(peak.items()))} "
                  f"HTTP 200={self.responses[user, 200]} HTTP 429={self.responses[user, 429]}")
        print(f"[PASS] Этап {self.stage}")

    async def _wait(self, condition, description: str, timeout: float = 15) -> None:
        try:
            await self.wait_until(condition, timeout)
        except TimeoutError as error:
            raise TimeoutError(
                f"За {timeout} с не подтверждено: {description}. "
                f"Маршруты={self.routing.routable_ids}, квоты={self.quota.quotas}, "
                f"ответы={dict(self.responses)}, A={self._peak(A)}, B={self._peak(B)}"
            ) from error

    def _check_final_limits(self) -> None:
        errors = []
        for user in (A, B):
            maximum = self.limits.get_max(user)
            if maximum != self.effective:
                errors.append(f"user={user} максимум {maximum}, ожидалось Q={self.effective}")
            local = self.limits.get_max_by_node(user)
            print(f"user={user}: " + ", ".join(f"{n}={local[n]}" for n in sorted(self.nodes)))
            for node, count in local.items():
                if count > self.q:
                    errors.append(f"user={user} {node}={count} превышает q={self.q}")
        if errors:
            raise AssertionError("\n".join(errors))
        print("[PASS] Локальные квоты соблюдены на протяжении всего испытания")

    async def check_scenario(self) -> None:
        print("Подготовка. Ожидание согласованных таблиц, квот и маршрутов")
        await self._wait(self._ready, "готовность трёх узлов", 60)
        if any(self.limits.get_max(u) for u in (A, B)):
            raise AssertionError("Требуется свежий стенд без предыдущих допусков пользователей 1 и 2")

        self._begin(1, "Насыщение квоты A")
        self.generator.start(A)
        await self._wait(lambda: self._saturated(A), "насыщение A и HTTP 429")
        self._report(A)

        self._begin(2, "Подключение B при продолжающейся нагрузке A")
        self.generator.start(B)
        await self._wait(lambda: self.independent and self._saturated(B),
                         "HTTP 200 для B между отказами A, насыщение B и HTTP 429")
        print(f"Отказов A на этапе 2: {self.responses[A, 429]}")
        self._report(B)

        self._begin(3, "Завершение запросов и освобождение окон")
        await self.generator.stop_all()
        await asyncio.sleep(self.window)
        print(f"[PASS] Этап 3. Дождались {self.responses.total()} оставшихся ответов, выдержка {self.window} с")

        self._begin(4, "Повторное насыщение A и B")
        for user in (A, B):
            # Keep the global admission history. Only the request selection changes.
            self.requests[user].clear()
            self.generator.start(user)
        await self._wait(lambda: all(self._saturated(u) for u in (A, B)),
                         "повторное насыщение и HTTP 429 обоих пользователей")
        await self.finish_observations()
        if not all(self._saturated(u) for u in (A, B)):
            raise AssertionError("После дочитывания журналов изменилось распределение допусков")
        self._report(A, B)
        print(f"Итог за окно {self.window} с. A={self.limits.get_max(A)}, B={self.limits.get_max(B)}")
        self._check_final_limits()
        print(f"Q={self.effective} достигнут, квоты независимы, повторное насыщение подтверждено, "
              f"глобальный лимит L={self.limit} соблюдён")
