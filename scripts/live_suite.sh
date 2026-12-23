#!/usr/bin/env bash
# Run only on a dedicated, already deployed Minikube. E02 and durability delete Pods.
set -euo pipefail
cd "$(dirname "$0")/.."
export A4_PROFILE=${A4_PROFILE:-a4-kafka}
export A4_NAMESPACE=${A4_NAMESPACE:-a4-kafka-finance}
[[ "$A4_PROFILE" == a4-* && "$A4_NAMESPACE" == a4-* && "$A4_NAMESPACE" != a4-kafka-bonus && ${A4_BONUS:-0} == 0 ]]
out=${1:-runs/live-$(date -u +%Y%m%dT%H%M%SZ)}
mkdir -p "$(dirname "$out")"
mkdir "$out"
minikube -p "$A4_PROFILE" status | tee "$out/profile.log"
bash scripts/ops.sh status | tee "$out/workloads.log"
bash scripts/ops.sh render > "$out/manifest.yaml"
kubectl --context "$A4_PROFILE" -n "$A4_NAMESPACE" get pods \
  -o custom-columns='POD:.metadata.name,IMAGE:.spec.containers[*].image,ID:.status.containerStatuses[*].imageID' > "$out/images.log"
bash scripts/ops.sh smoke | tee "$out/smoke.json"
for e in E01 E02 E03 E04 E05 E06; do
  bash "experiments/$e/run.sh" "$out/$e"
  bash "experiments/$e/verify.sh" "$out/$e" > "$out/$e-verifier.json"
done
python3 scripts/live_durability.py "$out/durability"
python3 - "$out" <<'PY'
from pathlib import Path
import sys,json
for name in ['E01','E02','E03','E04','E05','E06','durability']:
    result=json.loads((Path(sys.argv[1])/name/'result.json').read_text())
    if result['status']!='PASS_LIVE':
        raise SystemExit(f'{name}: missing live result')
    print(name, result['status'])
PY
