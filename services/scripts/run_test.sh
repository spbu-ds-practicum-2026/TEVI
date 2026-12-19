#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
isolated=false
if [[ $# == 1 && $1 == --isolated ]]; then
    isolated=true
elif [[ $# != 0 ]]; then
    echo "Использование: $0 [--isolated]" >&2
    exit 2
fi

python=${PYTHON:-python3}
if [[ -z ${PYTHON:-} && -z ${VIRTUAL_ENV:-} && -x services/.venv/bin/python ]]; then
    python=services/.venv/bin/python
fi
"$python" -c 'import httpx'

export TEVI_SERVICES="$PWD/services"
file="$TEVI_SERVICES/docker-compose.yml"
if "$isolated"; then
    project=$("$python" -c 'import uuid; print("tevitest-" + uuid.uuid4().hex[:12])')
else
    project=$(docker compose -f "$file" config --format json |
        "$python" -c 'import json, sys; print(json.load(sys.stdin)["name"])')
fi
export COMPOSE_PROJECT_NAME="$project"
compose=(docker compose -p "$project" -f "$file")
ready=false

cleanup() {
    local status=$? until
    if "$isolated"; then
        "${compose[@]}" unpause node4 >/dev/null 2>&1 || true
        if ! "${compose[@]}" down -v --rmi local; then
            echo "Не удалось удалить проект $project" >&2
            exit 1
        fi
    elif "$ready"; then
        until=$(docker info --format '{{.SystemTime}}') || until=
        if (( status != 0 )); then
            # T03 can leave node4 stopped, T04 can leave it paused.
            "${compose[@]}" unpause node4 >/dev/null 2>&1 || true
            "${compose[@]}" start --wait --wait-timeout 60 node4 ||
                echo "Проверьте состояние node4 в проекте $project" >&2
        fi
        echo "Контейнеры и тома проекта $project сохранены. Логи прогона:"
        printf 'docker compose -p %q -f services/docker-compose.yml logs --since %q' "$project" "$MIDDLEWARE_LOG_SINCE"
        if [[ -n "$until" ]]; then printf ' --until %q' "$until"; fi
        printf ' distributor node1 node2 node3 node4\n'
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if "$isolated"; then
    "${compose[@]}" build
else
    echo "Перезапуск проекта $project с сохранением контейнеров и журналов"
    "${compose[@]}" unpause node4 >/dev/null 2>&1 || true
    # Finish the previous processes before setting the collector's lower bound.
    "${compose[@]}" stop
fi
MIDDLEWARE_LOG_SINCE=$(docker info --format '{{.SystemTime}}')
export MIDDLEWARE_LOG_SINCE
up=(up -d --no-recreate --wait --wait-timeout 60)
if "$isolated" && [[ ${TEVI_DYNAMIC_PORT:-} == 1 ]]; then
    # D01 may run alongside the standard project on port 8080.
    "${compose[@]}" -f - "${up[@]}" <<'YAML'
services:
  distributor:
    ports: !override ["127.0.0.1::8080"]
YAML
    address=$("${compose[@]}" port distributor 8080)
    export TEVI_DISTRIBUTOR_URL="http://$address/v1/check"
else
    "${compose[@]}" "${up[@]}"
fi
ready=true

# A host tunnel may intercept Docker's published port even when the
# distributor passes its container-local healthcheck.
if ! "$isolated"; then
    distributor=$("${compose[@]}" ps -q distributor)
    cluster_ip=$(docker inspect -f "{{(index .NetworkSettings.Networks \"${project}_cluster\").IPAddress}}" "$distributor")
    TEVI_DISTRIBUTOR_URL=$("$python" - "$cluster_ip" <<'PYTHON'
import sys
import httpx

with httpx.Client(timeout=2, trust_env=False) as client:
    for host in ("127.0.0.1", sys.argv[1]):
        url = f"http://{host}:8080"
        try:
            response = client.get(url + "/health")
            if response.status_code == 200 and response.json() == {"status": "ok"}:
                print(url + "/v1/check")
                break
        except (httpx.HTTPError, ValueError):
            pass
    else:
        sys.exit("Распределитель недоступен с хоста через порт 8080 и сеть кластера")
PYTHON
    )
    export TEVI_DISTRIBUTOR_URL
    echo "Адрес для генератора: $TEVI_DISTRIBUTOR_URL"
fi
"$python" -u -m services.generator.services.new_generator.run_scenarios
