#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

selected=""
for python in "${PYTHON:-}" "$PWD/services/.venv/bin/python" "$PWD/../TEVI/services/.venv/bin/python" python3; do
    if [[ -n "$python" ]] && "$python" -c 'import sys, httpx; sys.exit(sys.version_info < (3, 11))' 2>/dev/null; then
        selected="$python"
        break
    fi
done
if [[ -z "$selected" ]]; then
    echo 'Нужен Python 3.11+ с httpx. См. TIMINGS.md, раздел «Запуск».' >&2
    exit 1
fi

export PYTHON="$selected"
if ! sudo -v || ! sudo -n true; then
    echo "Нет доступа sudo. Доступны только этапы 1–3." >&2
fi
export TEVI_DYNAMIC_PORT=1 COMPOSE_PROGRESS=quiet BUILDKIT_PROGRESS=quiet
exec ./services/scripts/run_test.sh --isolated
