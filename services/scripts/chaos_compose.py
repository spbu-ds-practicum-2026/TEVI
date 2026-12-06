import argparse
import json
import subprocess
import time
from pathlib import Path

SERVICES_DIR = Path(__file__).resolve().parents[1]


def compose(*args: str, quiet: bool = False) -> None:
    output = subprocess.DEVNULL if quiet else None

    subprocess.run(["docker", "compose", *args], cwd=SERVICES_DIR, check=True, stdout=output, stderr=output)


def inspect_status(container_id: str, template: str) -> str:
    return subprocess.check_output(["docker", "inspect", "--format", template, container_id], text=True, stderr=subprocess.PIPE,).strip()


def print_failure_snapshot(failed_id, survivor_ids, node_states, distributor_table):
    print(f"\nСостояние {failed_id} глазами остальных участников")

    for node_id in survivor_ids:
        state = node_states.get(node_id)
        if state is None:
            print(f"{node_id}: нет данных")
            continue

        entry = state["table"].get(failed_id)
        print(f"{node_id}: {entry}, " f"n={state['n']}, q={state['q']}, ready={state.get('ready', '?')}")

    print(f"Распределитель: {distributor_table.get(failed_id)}")


def print_recovery_snapshot(recovered_id, node_ids, node_states, distributor_table):
    other_ids = [node_id for node_id in node_ids if node_id != recovered_id]
    print_failure_snapshot(recovered_id, other_ids, node_states, distributor_table)

    state = node_states.get(recovered_id)
    if state is None:
        print(f"\n{recovered_id}: ещё нет данных от самого узла")
        return

    print(f"\nПолная таблица {recovered_id}")
    for node_id, entry in sorted(state["table"].items()):
        print(f"  {node_id}: {entry}")

    own_entry = state["table"].get(recovered_id, {})
    print(f"  n={state['n']}, q={state['q']}, ready={own_entry.get('ready', '?')}")


def run_scenario(disrupt, restore, failure_check, recovery_check, config, *, quiet=False) -> tuple[float, float]:
    if not quiet:
        print("\nЭтап 1. Проверяем отключение контейнера")

    disrupt()

    try:
        started = time.monotonic()
        wait_until(failure_check, config["failure_timeout_s"], "Контейнер не перешёл в ожидаемое состояние",)
        failure_wait_s = time.monotonic() - started

        if not quiet:
            print("Отключение подтверждено. Возвращаем контейнер.")
    finally:
        restore()

    if not quiet:
        print("\nЭтап 2. Проверяем восстановление контейнера")

    started = time.monotonic()
    wait_until(recovery_check, config["recovery_timeout_s"], "Контейнер не вернулся в healthy",)
    recovery_wait_s = time.monotonic() - started

    return failure_wait_s, recovery_wait_s


def recovery_converged(recovered_id, node_ids, incarnation_before, node_states, distributor_table, routable_ids, expected_n, expected_q) -> bool:
    recovered = node_states.get(recovered_id)

    if recovered is None: # Состояние самого узла
        return False

    table = recovered["table"]
    if set(table) != set(node_ids): # Состав таблицы
        return False

    entry = table[recovered_id]
    if entry["status"] != "alive" or entry["ready"] != True: # Состояние самого себя
        return False
    if entry["incarnation"] <= incarnation_before: # Количество инкарнаций
        return False

    if distributor_table.get(recovered_id) != entry: # Строка в распределителе совпадает с той которую сообщил узел
        return False
    if recovered_id not in routable_ids: # Узел должен быть в списке узлов которым распределитель может отправлять запросы
        return False

    for node_id in node_ids: # Таблицы и квоты всех узлов
        state = node_states.get(node_id)
        if state is None or state["table"] != table:
            return False
        if state["n"] != expected_n or state["q"] != expected_q:
            return False

    return True


def failure_converged(failed_id, survivor_ids, node_states, distributor_table, expected_n, expected_q) -> bool:
    distributor_entry = distributor_table.get(failed_id, {})
    if distributor_entry.get("status") != "dead":
        return False

    for node_id in survivor_ids:
        state = node_states.get(node_id)
        if state is None:
            return False

        entry = state["table"].get(failed_id, {})
        if entry.get("status") != "dead":
            return False

        if state["n"] != expected_n or state["q"] != expected_q:
            return False

    return True


def wait_until(condition, timeout_s: float, error_message: str) -> None:
    deadline = time.monotonic() + timeout_s

    while time.monotonic() < deadline:
        if condition():
            return

        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.5, remaining))

    raise TimeoutError(error_message)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--failure", choices=("pause", "stop"), default="pause")
    parser.add_argument("--quiet", action="store_true")
    args = parser.parse_args()

    node = "node2"
    recovery = {"pause": "unpause", "stop": "start"}[args.failure]
    expected_status = {"pause": "paused", "stop": "exited"}[args.failure]

    print(f"Узел: {node}, тип сбоя: {args.failure}", flush=True)

    try:
        config_path = SERVICES_DIR / "config" / "chaos.json"
        config = json.loads(config_path.read_text(encoding="utf-8"))

        container_id = subprocess.check_output(["docker", "compose", "ps", "-q", node], cwd=SERVICES_DIR, text=True, stderr=subprocess.PIPE,).strip()

        if not container_id:
            raise RuntimeError(f"Контейнер сервиса {node} не запущен")

        failure_wait_s, recovery_wait_s = run_scenario(
            disrupt=lambda: compose(args.failure, node, quiet=args.quiet),
            restore=lambda: compose(recovery, node, quiet=args.quiet),
            failure_check=lambda: (inspect_status(container_id, "{{.State.Status}}") == expected_status),
            recovery_check=lambda: (inspect_status(container_id, "{{.State.Health.Status}}") == "healthy"),
            config=config,
            quiet=args.quiet,
        )

    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        if not args.quiet:
            print(error)
        print("Проверка контейнера не пройдена")
        return 1

    if not args.quiet:
        print("\nСводка проверки контейнера")
        print(f"Узел: {node}, тип сбоя: {args.failure}")
        print(f"Отключение подтверждено за {failure_wait_s:.3f} с после команды")
        print(f"Статус healthy получен за {recovery_wait_s:.3f} с после команды возврата")

    print("Проверка контейнера пройдена")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())