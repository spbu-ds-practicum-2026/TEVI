#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
unset PYTHONHOME PYTHONPATH

prepare() {
    local env="$PWD/services/$1"
    shift
    if [[ ! -x "$env/bin/python" ]]; then
        python3 -m venv "$env"
    fi
    "$env/bin/python" -c 'import sys
if sys.version_info < (3, 11) or sys.prefix == sys.base_prefix:
    sys.exit("Требуется виртуальное окружение Python 3.11+")
'
    "$env/bin/python" -m pip --require-virtualenv install "$@"
}

prepare .venv -r services/node/requirements.txt \
    -r services/distributor/requirements.txt \
    -r services/generator/services/new_generator/requirements.txt
prepare .venv-target -r services/generator/services/target/requirements-test.txt
echo "Окружения TEVI готовы."
