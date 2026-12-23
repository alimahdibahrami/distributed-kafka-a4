#!/usr/bin/env bash
set -euo pipefail
test -d "${1:?provide run evidence directory}"
printf '%s\n' 'No data removed. Run teardown restores the Analytics deployment. Consult the runbook after an interrupted run.'
