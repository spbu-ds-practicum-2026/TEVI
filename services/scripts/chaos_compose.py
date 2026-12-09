import argparse
import json
import math
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

SERVICES_DIR = Path(__file__).resolve().parents[1]
STATE_PATH = "/internal/state"

# The runner is on the host. A process in the distributor can reach the
# internal Compose addresses of all nodes, including a node after it restarts.
STATE_PROBE = """
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


def read_state(item):
    name, url = item
    try:
        with urlopen(url, timeout=1) as response:
            return name, json.load(response)
    except HTTPError as error:
        if error.code == 503:
            return name, None
        raise RuntimeError(f"{name}: GET {url} returned HTTP {error.code}") from error
    except (URLError, TimeoutError, OSError):
        return name, None


urls = json.loads(sys.argv[1])
with ThreadPoolExecutor(max_workers=len(urls)) as pool:
    print(json.dumps(dict(pool.map(read_state, urls.items()))))
"""


def compose(*args: str, quiet: bool = False) -> None:
    output = subprocess.DEVNULL if quiet else None

    subprocess.run(["docker", "compose", *args], cwd=SERVICES_DIR, check=True, stdout=output, stderr=output)


# Опрашивает выбранные узлы и распределитель
def read_snapshot(cluster, node_ids):
    # Например "n1": "http://node1:8080/internal/state"
    urls = {node_id: cluster["nodes"][node_id] + STATE_PATH for node_id in node_ids}
    urls["distributor"] = cluster["distributor_addr"].rstrip("/") + STATE_PATH

    # Опрос распределителя
    result = subprocess.run(["docker", "compose", "exec", "-T", "distributor", "python", "-c", STATE_PROBE, json.dumps(urls)], cwd=SERVICES_DIR, capture_output=True, text=True, timeout=5)
    if result.returncode:
        detail = result.stderr.strip().splitlines()
        raise RuntimeError(detail[-1] if detail else "Не удалось опросить кластер")

    states = json.loads(result.stdout)
    distributor = states.pop("distributor")
    states = {node_id: state for node_id, state in states.items() if state is not None}
    for state in states.values():
        state["table"] = membership_rows(state["table"])
    if distributor is None:
        return states, {}, []
    return states, membership_rows(distributor["table"]), distributor["routable_ids"]


# Оставляет только три поля в таблице с узлами
def membership_rows(table):
    return {node_id: {field: entry[field] for field in ("status", "incarnation", "ready")}
        for node_id, entry in table.items()}


# Что каждый участник знает об отключённом узле
def print_failure_snapshot(failed_id, survivor_ids, node_states, distributor_table, routable_ids):
    print(f"\nСостояние {failed_id} глазами остальных участников")

    for node_id in survivor_ids:
        state = node_states.get(node_id)
        if state is None:
            print(f"{node_id}: нет данных")
            continue

        entry = state["table"].get(failed_id)
        print(f"{node_id}: {entry}, n={state['n']}, q={state['q']}, ready={state.get('ready', '?')}")

    print(f"Распределитель: {distributor_table.get(failed_id)}, "
          f"в списке узлов куда можно отправлять запросы: {failed_id in routable_ids}")


# Как кластер видит восстановленный узел и что сам восстановленный узел знает о кластере
def print_recovery_snapshot(recovered_id, node_ids, node_states, distributor_table, routable_ids):
    other_ids = [node_id for node_id in node_ids if node_id != recovered_id]
    print_failure_snapshot(recovered_id, other_ids, node_states, distributor_table, routable_ids)

    state = node_states.get(recovered_id)
    if state is None:
        print(f"\n{recovered_id}: ещё нет данных от самого узла")
        return

    print(f"\nПолная таблица {recovered_id}")
    for node_id, entry in sorted(state["table"].items()):
        print(f"  {node_id}: {entry}")

    print(f"  n={state['n']}, q={state['q']}, ready={state['ready']}")


# Задаёт порядок действий: отключить узел → дождаться реакции кластера → вернуть узел → дождаться восстановления
def run_scenario(disrupt, restore, failure_check, recovery_check, config, *, quiet=False) -> None:
    if not quiet:
        print("\nЭтап 1. Ждём согласия о падении и пересчёта квот")

    disrupt()

    try:
        wait_until(failure_check, config["failure_timeout_s"], "Кластер не согласовал падение узла и квоты")
        if not quiet:
            print("Падение согласовано, квоты обновились. Возвращаем узел.")
    finally:
        restore()

    if not quiet:
        print("\nЭтап 2. Ждём согласия о восстановлении узла")

    wait_until(recovery_check, config["recovery_timeout_s"], "Кластер не согласовал восстановление узла")


# Отвечает на вопрос: по данным текущего опроса кластер уже согласовал восстановление узла?
def recovery_converged(recovered_id, node_ids, incarnation_before, node_states, distributor_table, routable_ids, expected_n, expected_q) -> bool:
    recovered = node_states.get(recovered_id)

    if recovered is None:
        return False

    table = recovered["table"]
    if set(table) != set(node_ids): # Состав таблицы
        return False

    entry = table[recovered_id]
    if entry["status"] != "alive" or entry["ready"] is not True or recovered["ready"] is not True: # Что узел говорит сам о себе
        return False
    if entry["incarnation"] <= incarnation_before:
        return False

    if distributor_table.get(recovered_id) != entry:
        return False
    if recovered_id not in routable_ids:
        return False

    return tables_and_quotas_match(node_ids, node_states, table, expected_n, expected_q)


# Сверяет таблицы и квоты всех узлов
def tables_and_quotas_match(node_ids, node_states, table, expected_n, expected_q):
    for node_id in node_ids:
        state = node_states.get(node_id)
        if state is None or state["table"] != table:
            return False
        if state["n"] != expected_n or state["q"] != expected_q:
            return False
        if state["ready"] is not table[node_id]["ready"]:
            return False

    return True


# Все пересчитали квоты после падения?
def failure_converged(failed_id, survivor_ids, node_states, distributor_table, expected_n, expected_q) -> bool:
    if not failure_seen(failed_id, survivor_ids, node_states, distributor_table):
        return False

    return all(node_states[node_id]["n"] == expected_n and node_states[node_id]["q"] == expected_q for node_id in survivor_ids)


# Все согласны, что n2 упал?
def failure_seen(failed_id, survivor_ids, node_states, distributor_table):
    entry = distributor_table.get(failed_id, {})
    if entry.get("status") != "dead":
        return False

    for node_id in survivor_ids:
        peer_entry = node_states.get(node_id, {}).get("table", {}).get(failed_id, {})
        if peer_entry.get("status") != "dead" or peer_entry.get("incarnation") != entry["incarnation"]:
            return False
    return True


# Можно ли уже отключать узел?
def initially_converged(node_ids, node_states, distributor_table, routable_ids, expected_q):
    if set(distributor_table) != set(node_ids) or set(routable_ids) != set(node_ids):
        return False
    if any(entry["status"] != "alive" or entry["ready"] is not True for entry in distributor_table.values()):
        return False

    return tables_and_quotas_match(node_ids, node_states, distributor_table, len(node_ids), expected_q)


def wait_until(condition, timeout_s: float, error_message: str) -> None:
    deadline = time.monotonic() + timeout_s

    while time.monotonic() < deadline:
        if condition() and time.monotonic() <= deadline:
            return

        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.5, remaining))

    raise TimeoutError(error_message)


# В каком промежутке времени хотя бы один узел впервые увидел мертвый узел как dead?
class FirstObservedTransition:
    def __init__(self, node_ids, baseline_started_s: float):
        self.last_negative_s = dict.fromkeys(node_ids, baseline_started_s)
        self.first_positive_s: dict[str, float] = {}

    def record(self, node_id: str, positive: bool, started_s: float, ended_s: float) -> None:
        if positive:
            self.first_positive_s.setdefault(node_id, ended_s)
        elif node_id not in self.first_positive_s:
            self.last_negative_s[node_id] = started_s

    def bounds(self) -> tuple[float, float] | None:
        if not self.first_positive_s:
            return None
        return min(self.last_negative_s.values()), min(self.first_positive_s.values())


def elapsed_bounds(start, end):
    return end[0] - start[1], end[1] - start[0]


@dataclass
class ScenarioReport:
    failure_detected: bool = False
    dead_s: float | None = None
    failure_s: float | None = None
    recovery_detected: bool = False
    incarnation: int | None = None
    quarantine_finished: bool = False
    quotas_lowered: bool = False
    routable: bool = False
    recovery_s: float | None = None
    timings: dict[str, tuple[float, float, float]] = field(default_factory=dict)

    def verify_delay(self, name, start, end, minimum):
        earliest, latest = elapsed_bounds(start, end)
        self.timings[name] = earliest, latest, minimum
        if latest < minimum:
            raise RuntimeError(f"{name} нарушен: максимум {latest:.3f} с при минимуме {minimum:g} с")

    def print_summary(self, failed_id, node, failure, *, check_timings, quota_changes):
        def answer(value):
            return "да" if value else "не подтверждено"

        def quota_answer(observed):
            return answer(observed) if quota_changes else "значение q совпадает при обоих n"

        def duration(value):
            return f"{value:.3f} с" if value is not None else "не достигнуто"

        print("\nСводка chaos-теста")
        print(f"Узел {failed_id} ({node}), сбой {failure}")
        print(f"Падение обнаружено: {answer(self.failure_detected)}")
        print(f"Все участники видят Dead: {answer(self.dead_s is not None)}")
        print(f"Квоты после падения обновились: {quota_answer(self.failure_s is not None)}")
        print(f"Согласие о падении: {duration(self.dead_s)}")
        print(f"Согласие о падении с учётом квот: {duration(self.failure_s)}")
        print(f"Восстановление обнаружено: {answer(self.recovery_detected)}")
        print(f"Инкарнация повысилась: {self.incarnation if self.incarnation is not None else 'не подтверждено'}")
        print(f"Выход из карантина наблюдался: {answer(self.quarantine_finished)}")
        print(f"Остальные узлы понизили квоту: {quota_answer(self.quotas_lowered)}")
        print(f"Узел снова в списке маршрутизации: {answer(self.routable)}")
        print(f"Согласие о восстановлении с учётом маршрутизации: {duration(self.recovery_s)}")
        if not check_timings:
            return

        for name in ("T_hold", "T_start", "H"):
            bounds = self.timings.get(name)
            if name == "T_hold" and not quota_changes:
                details = "рост q неприменим при выбранном L"
            elif bounds is None:
                details = "переходы не зафиксированы"
            else:
                outcome = "порог попадает в погрешность опроса"
                earliest, latest, minimum = bounds
                if latest < minimum:
                    outcome = "нарушен"
                elif earliest >= minimum:
                    outcome = "выдержан"
                details = f"{outcome}, интервал {earliest:.3f}–{latest:.3f} с, минимум {minimum:g} с"
            print(f"{name}: {details}")


class RecoveryObservations:
    def __init__(self, restored_s, failed_id):
        self.restored_s = restored_s
        self.quarantine_start = None
        self.quarantine_end = None
        self.eligible = FirstObservedTransition([failed_id], restored_s)
        self.eligible_incarnation = None
        self.routing = FirstObservedTransition([failed_id], restored_s)
        self.previous_view_s = restored_s

    def record_quarantine(self, ready, *, fresh, started_s, ended_s):
        if self.quarantine_end is not None:
            return

        if ready is False:
            self.quarantine_start = self.quarantine_start or (self.restored_s, ended_s)
            self.last_unready_s = started_s
        elif ready is True and fresh and self.quarantine_start is not None:
            self.quarantine_end = self.last_unready_s, ended_s

    def record_routing(self, failed_id, entry, routed, fresh, started_s, ended_s):
        eligible = fresh and entry["ready"] is True
        if routed and not eligible:
            raise RuntimeError("H нарушен: распределитель включил узел в маршрутизацию до актуального Alive + ready")

        incarnation = entry["incarnation"] if eligible else None
        if incarnation != self.eligible_incarnation:
            # H belongs to one uninterrupted alive-and-ready incarnation.
            self.eligible = FirstObservedTransition([failed_id], self.previous_view_s)
            self.eligible_incarnation = incarnation

        if not routed and self.routing.bounds() is not None:
            self.routing = FirstObservedTransition([failed_id], started_s)
        self.eligible.record(failed_id, eligible, started_s, ended_s)
        self.routing.record(failed_id, routed, started_s, ended_s)
        self.previous_view_s = started_s


def main() -> int:
    parser = argparse.ArgumentParser(description="Проверка падения и восстановления одного узла TEVI")
    parser.add_argument("--node", default="n2", help="Идентификатор узла из cluster.json (по умолчанию n2)")
    parser.add_argument("--failure", choices=("pause", "stop"), default="pause", help="Способ отключить узел (по умолчанию pause)")
    parser.add_argument("--quiet", action="store_true", help="Вывести только запуск и итог")
    parser.add_argument("--check-timings", action="store_true", help="Проверять T_hold, T_start и H")
    args = parser.parse_args()

    failed_id = args.node
    recovery = {"pause": "unpause", "stop": "start"}[args.failure]
    print(f"Запуск chaos-теста. Узел {failed_id}, сбой {args.failure}", flush=True)

    report = ScenarioReport()
    node = failed_id
    quota_changes = None

    try:
        config_dir = SERVICES_DIR / "config"
        config = json.loads((config_dir / "chaos.json").read_text(encoding="utf-8"))
        cluster = json.loads((config_dir / "cluster.json").read_text(encoding="utf-8"))
        for key in ("failure_timeout_s", "recovery_timeout_s"):
            if not math.isfinite(config[key]) or config[key] <= 0:
                raise ValueError(f"{key} должен быть положительным числом секунд")

        node_ids = list(cluster["nodes"])
        if failed_id not in node_ids or len(node_ids) < 2:
            raise ValueError("Укажи существующий узел кластера с двумя или более узлами")
        node = urlsplit(cluster["nodes"][failed_id]).hostname
        if not node:
            raise ValueError(f"В cluster.json не указан адрес сервиса для {failed_id}")

        survivor_ids = [node_id for node_id in node_ids if node_id != failed_id]
        initial_n = len(node_ids)
        initial_q = cluster["L"] // initial_n
        failure_n = len(survivor_ids)
        failure_q = cluster["L"] // failure_n
        quota_changes = failure_q > initial_q
        if args.check_timings:
            hold_s = start_s = cluster["T"] + cluster["T_grace"]
            debounce_s = cluster["H"]

        incarnation_before = None
        last_failure_snapshot = None
        last_recovery_snapshot = None

        def check_initial():
            nonlocal incarnation_before
            states, table, routable = read_snapshot(cluster, node_ids)
            if not initially_converged(node_ids, states, table, routable, initial_q):
                return False
            incarnation_before = states[failed_id]["table"][failed_id]["incarnation"]
            return True

        wait_until(check_initial, config["failure_timeout_s"], "До сбоя кластер не согласовал таблицы и квоты",)

        def disrupt():
            nonlocal failed_at, dead, higher_quota
            failed_at = time.monotonic()
            dead = FirstObservedTransition(survivor_ids, failed_at)
            higher_quota = FirstObservedTransition(survivor_ids, failed_at)
            compose(args.failure, node, quiet=args.quiet)

        def restore():
            nonlocal restored_at, recovery_observations
            restored_at = time.monotonic()
            recovery_observations = RecoveryObservations(restored_at, failed_id)
            compose(recovery, node, quiet=args.quiet)

        failed_at = restored_at = None
        dead = higher_quota = recovery_observations = None

        def fresh_view(row):
            return row.get("status") == "alive" and row["incarnation"] > incarnation_before

        def check_failure():
            nonlocal last_failure_snapshot
            started_s = time.monotonic()
            snapshot = read_snapshot(cluster, survivor_ids)
            ended_s = time.monotonic()
            states, table, routable = snapshot
            if not args.quiet and snapshot != last_failure_snapshot:
                print_failure_snapshot(failed_id, survivor_ids, *snapshot)
                last_failure_snapshot = snapshot

            view_statuses = [table.get(failed_id, {}).get("status")]
            for node_id, state in states.items():
                status = state["table"].get(failed_id, {}).get("status")
                view_statuses.append(status)
                if args.check_timings and quota_changes:
                    if status is not None:
                        dead.record(node_id, status == "dead", started_s, ended_s)
                    higher_quota.record(node_id, state["q"] > initial_q, started_s, ended_s)
            report.failure_detected |= any(status in ("suspect", "dead") for status in view_statuses)
            if report.dead_s is None and failure_seen(failed_id, survivor_ids, states, table):
                report.dead_s = ended_s - failed_at
            if args.check_timings and quota_changes and dead.bounds() and higher_quota.bounds():
                report.verify_delay("T_hold", dead.bounds(), higher_quota.bounds(), hold_s)

            converged = failed_id not in routable and failure_converged(failed_id, survivor_ids, states, table, failure_n, failure_q)
            if converged:
                report.failure_s = ended_s - failed_at
            return converged

        def check_recovery():
            nonlocal last_recovery_snapshot
            started_s = time.monotonic()
            snapshot = read_snapshot(cluster, node_ids)
            ended_s = time.monotonic()
            states, table, routable = snapshot
            if not args.quiet and snapshot != last_recovery_snapshot:
                print_recovery_snapshot(failed_id, node_ids, *snapshot)
                last_recovery_snapshot = snapshot

            own_state = states.get(failed_id)
            entry = own_state["table"].get(failed_id, {}) if own_state else {}
            incarnation = entry.get("incarnation", incarnation_before)
            distributor_entry = table.get(failed_id, {})
            report.recovery_detected |= fresh_view(distributor_entry) or any(
                fresh_view(states.get(peer_id, {}).get("table", {}).get(failed_id, {}))
                for peer_id in survivor_ids
            )
            if incarnation > incarnation_before and (report.incarnation is None or incarnation > report.incarnation):
                report.incarnation = incarnation
                if not args.quiet:
                    print(f"Инкарнация {failed_id} выросла: {incarnation_before} → {incarnation}")

            if own_state is not None:
                recovery_observations.record_quarantine(own_state["ready"], fresh=fresh_view(entry), started_s=started_s, ended_s=ended_s)
            quarantine_start = recovery_observations.quarantine_start
            quarantine_end = recovery_observations.quarantine_end
            report.quarantine_finished = quarantine_end is not None
            report.quotas_lowered |= quota_changes and all(
                states.get(peer_id, {}).get("q") == initial_q for peer_id in survivor_ids
            )
            routed = failed_id in routable
            report.routable |= routed
            if args.check_timings:
                if quarantine_end is not None:
                    report.verify_delay("T_start", quarantine_start, quarantine_end, start_s)
                if table or routed:
                    recovery_observations.record_routing(
                        failed_id, distributor_entry, routed, fresh_view(distributor_entry), started_s, ended_s
                    )
                if routed:
                    report.verify_delay(
                        "H", recovery_observations.eligible.bounds(), recovery_observations.routing.bounds(), debounce_s
                    )

            converged = recovery_converged(
                failed_id, node_ids, incarnation_before, states, table,
                routable, initial_n, initial_q,
            )
            if converged:
                if args.check_timings and not report.quarantine_finished:
                    raise RuntimeError("T_start: не удалось увидеть ready=false и последующий выход из карантина")
                report.recovery_s = ended_s - restored_at
            return converged

        run_scenario(disrupt, restore, check_failure, check_recovery, config, quiet=args.quiet)

    except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        if not args.quiet:
            print(error)
        passed = False
    else:
        passed = True

    if not args.quiet:
        report.print_summary(
            failed_id, node, args.failure, check_timings=args.check_timings, quota_changes=quota_changes
        )
    print("Chaos-тест пройден" if passed else "Chaos-тест не пройден")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
