#!/usr/bin/env bash
# Общая подготовка запуска. Подключается из run_*.sh.
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
unset PYTHONHOME PYTHONPATH
python="$PWD/services/.venv/bin/python"
if [[ ! -x "$python" ]] || ! "$python" -c 'import sys, httpx, fastapi, uvicorn, pydantic; sys.exit(sys.prefix == sys.base_prefix or sys.version_info < (3, 11))' 2>/dev/null; then
    echo "Окружение TEVI не готово. Выполните команду:" >&2
    printf '%q\n' "$PWD/services/scripts/setup_test_env.sh" >&2
    exit 1
fi
