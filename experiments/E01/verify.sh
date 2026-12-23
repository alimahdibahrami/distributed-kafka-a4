#!/usr/bin/env bash
set -euo pipefail
exec python3 "$(dirname "$0")/../../scripts/experiment.py" verify E01 "$@"
