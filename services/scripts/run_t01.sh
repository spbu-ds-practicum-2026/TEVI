#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
python=${PYTHON:-.venv/bin/python}
"$python" -c 'import httpx'

echo '=== T01. Запуск и стабилизация кластера ==='
docker compose stop
since=$(docker info --format '{{.SystemTime}}')
show_logs() {
    local until
    until=$(docker info --format '{{.SystemTime}}')
    echo "=== Логи T01 от $since до $until ==="
    docker compose logs --no-color --timestamps --since "$since" --until "$until"
}
trap show_logs EXIT
docker compose up -d --no-recreate --wait --wait-timeout 90
docker compose ps

echo 'Ожидание согласования таблиц и окончания карантина...'
port=$(docker compose port distributor 8080)
"$python" - "$since" "${port##*:}" <<'PY'
import asyncio, json, subprocess, sys, time
from generator.services.new_generator.framework.checkers import ActiveGroupChecker, MembershipChecker, RoutingChecker
from generator.services.new_generator.generator import Generator

with open("config/cluster.json") as file:
    nodes = set(json.load(file)["nodes"])
deadline = time.monotonic() + 60
while time.monotonic() < deadline:
    logs = subprocess.check_output(
        ["docker", "compose", "logs", "--no-color", "--no-log-prefix", "--since", sys.argv[1]],
        text=True, timeout=10)
    membership, group, routing = MembershipChecker(), ActiveGroupChecker(), RoutingChecker()
    for line in logs.splitlines():
        if line.startswith("{"):
            event = json.loads(line)
            for checker in (membership, group, routing):
                checker.process_event(event)
    if membership.consistent(nodes, "alive") and group.active == nodes == set(routing.routable_ids):
        break
    time.sleep(1)
else:
    sys.exit("[FAIL] За 60 с кластер не стабилизировался")

print("[PASS] Таблицы согласованы, в маршрутизации", ", ".join(sorted(nodes)))

async def probe():
    results = []
    generator = Generator(f"http://127.0.0.1:{sys.argv[2]}/v1/check", 1, results.append)
    try:
        # Однократная отправка без запуска периодической генерации.
        await generator._send("1", "1")
    finally:
        await generator.close()
    result, = results
    print(f"[CLIENT] user={result.user_id} request={result.request_id} status={result.status}")
    if result.status != 200:
        sys.exit("[FAIL] Контрольный запрос не получил HTTP 200")
    print("[PASS] T01")

asyncio.run(probe())
PY
