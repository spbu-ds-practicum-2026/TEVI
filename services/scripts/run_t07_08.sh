#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/test_env.sh"

"$python" -m services.scripts.test_t07
"$python" -m services.scripts.test_t08
