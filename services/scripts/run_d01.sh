#!/usr/bin/env bash
set -euo pipefail

export TEVI_DYNAMIC_PORT=1 COMPOSE_PROGRESS=quiet BUILDKIT_PROGRESS=quiet
exec "$(dirname "${BASH_SOURCE[0]}")/run_test.sh" --isolated
