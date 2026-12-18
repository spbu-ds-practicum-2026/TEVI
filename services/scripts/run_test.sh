#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
python=${PYTHON:-python3}
if [[ -z ${PYTHON:-} && -z ${VIRTUAL_ENV:-} && -x services/.venv/bin/python ]]; then
    python=services/.venv/bin/python
fi
"$python" -c 'import httpx'

export TEVI_SERVICES="$PWD/services"
project=$("$python" -c 'import uuid; print("tevitest-" + uuid.uuid4().hex[:12])')
export COMPOSE_PROJECT_NAME="$project"
compose=(docker compose -p "$project" -f "$TEVI_SERVICES/docker-compose.yml")

cleanup() {
    local status=$?
    "${compose[@]}" unpause node4 >/dev/null 2>&1 || true
    if ! "${compose[@]}" down -v --rmi local; then
        echo "Не удалось удалить проект $project" >&2
        exit 1
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" build
MIDDLEWARE_LOG_SINCE=$(docker info --format '{{.SystemTime}}')
export MIDDLEWARE_LOG_SINCE
"${compose[@]}" up -d --wait --wait-timeout 60
"$python" -u -m services.generator.services.new_generator.run_scenarios
