#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")/.."
R=${1:?fresh output directory}
mkdir -p "$R/schemas"
export R
for f in configmap-v1 service-v1 statefulset-apps-v1 deployment-apps-v1 job-batch-v1; do
  curl -fsSL "https://raw.githubusercontent.com/yannh/kubernetes-json-schema/master/v1.33.6-standalone-strict/$f.json" -o "$R/schemas/$f.json"
done
kubectl version --client
bash scripts/ops.sh render > "$R"/core.yaml
bash scripts/ops.sh render infra > "$R"/infra.yaml
A4_NAMESPACE=a4-kafka-bonus A4_BONUS=1 bash scripts/ops.sh render > "$R"/bonus.yaml
A4_NAMESPACE=a4-kafka-bonus A4_BONUS=1 bash scripts/ops.sh render infra > "$R"/infra-bonus.yaml
A4_IMAGE="registry.example:5000/a/b@sha256:$(printf '1%.0s' {1..64})" bash scripts/ops.sh render > "$R"/digest-test.yaml
for job in migrate init-topic; do
 sed -e "s/BOOTSTRAP_ACTION/$job/g" -e "s|BOOTSTRAP_IMAGE|a4-finance:1.0.1-r1|g" kubernetes/bootstrap-job.yaml > "$R/$job.yaml"
done
for bad in 'registry.example:5000/a4' 'demo@sha256:1234' 'bad/missing'; do
 if A4_IMAGE="$bad" bash scripts/ops.sh render >/dev/null 2>&1; then exit 1; fi
done
printf 'password=placeholder\ndsn=example\n'|kubectl create secret generic a4-db --from-env-file=/dev/stdin --dry-run=client -o name
python -B scripts/static_check.py "$R/schemas" "$R"/*.yaml
python -B - <<'PY'
import yaml,json,jsonschema,pathlib
import os
root=pathlib.Path(os.environ['R'])
for f in ['core','bonus','infra','infra-bonus','digest-test']:
 docs={(d['kind'],d['metadata']['name']):d for d in yaml.safe_load_all((root/(f+'.yaml')).read_text())}
 assert docs['StatefulSet','kafka']['spec']['replicas']==(3 if 'bonus' in f else 1)
 assert docs['ConfigMap','a4-settings']['data']['A4_PARTITIONS']=='3'
 assert docs['ConfigMap','a4-settings']['data']['A4_RF']==('3' if 'bonus' in f else '1')
 assert docs['Service','kafka-peer']['spec']['clusterIP']=='None'
 assert all(docs['StatefulSet',role]['spec']['volumeClaimTemplates'] for role in ['kafka','postgres'])
 apps=[d for (k,name),d in docs.items() if k=='Deployment']
 assert len(apps)==(0 if 'infra' in f else 3)
 for app in apps:
  ctr=app['spec']['template']['spec']['containers'][0]
  assert ctr['args']==[app['metadata']['name']]
  assert ctr['image']==('registry.example:5000/a/b@sha256:'+'1'*64 if f=='digest-test' else 'a4-finance:1.0.1-r1')
 print(f,'PASS semantic checks')
PY
