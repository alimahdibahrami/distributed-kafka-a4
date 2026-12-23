#!/usr/bin/env bash
set -euo pipefail
exec python3 "$(dirname "$0")/../../scripts/experiment.py" run E03 "$@"
