#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
python=${PYTHON:-python3}
if [[ -z ${PYTHON:-} && -z ${VIRTUAL_ENV:-} && -x services/.venv/bin/python ]]; then
    python=services/.venv/bin/python
fi
"$python" -c 'import httpx'

work=$(mktemp -d /tmp/tevit02.XXXXXXXXXX)
export TEVI_SERVICES="$work"
export COMPOSE_PROJECT_NAME="tevit02-${work##*.}"
COMPOSE_PROJECT_NAME=${COMPOSE_PROJECT_NAME,,}
compose=(docker compose -p "$COMPOSE_PROJECT_NAME" -f "$work/docker-compose.yml")
started=false

cleanup() {
    local status=$?
    if "$started" && ! "${compose[@]}" down -v --rmi local; then
        echo "Не удалось удалить проект $COMPOSE_PROJECT_NAME. Файлы сохранены в $work" >&2
        exit 1
    fi
    rm -rf -- "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Resolve anchors and absolute build paths before moving the Compose file.
docker compose -p "$COMPOSE_PROJECT_NAME" -f services/docker-compose.yml config --format json > "$work/compose.json"
"$python" - <<'PY'
import json
import os
from pathlib import Path

work = Path(os.environ["TEVI_SERVICES"])
cluster = json.loads(Path("services/config/cluster.json").read_text())
del cluster["nodes"]["n4"]
cluster["n0"] = len(cluster["nodes"])
config = work / "config/cluster.json"
config.parent.mkdir()
config.write_text(json.dumps(cluster))

compose = json.loads((work / "compose.json").read_text())
del compose["services"]["node4"]
del compose["volumes"]["node4-data"]
for service in compose["services"].values():
    for mount in service.get("volumes", []):
        if mount["target"] == "/app/config/cluster.json":
            mount["source"] = str(config.resolve())
(work / "docker-compose.yml").write_text(json.dumps(compose))
PY

started=true
"${compose[@]}" build
MIDDLEWARE_LOG_SINCE=$(docker info --format '{{.SystemTime}}')
export MIDDLEWARE_LOG_SINCE
"${compose[@]}" up -d --wait --wait-timeout 60
"$python" -u -m services.generator.services.new_generator.run_scenarios
