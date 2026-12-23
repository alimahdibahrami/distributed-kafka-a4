#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
PROFILE=${A4_PROFILE:-a4-kafka}
NS=${A4_NAMESPACE:-a4-kafka-finance}
IMAGE=${A4_IMAGE:-a4-finance:1.0.1-r1}
[[ "$IMAGE" =~ ^[a-zA-Z0-9._/@:-]+$ && "$IMAGE" =~ (:([[:alnum:]_][[:alnum:]_.-]{0,127})|@sha256:[0-9a-f]{64})$ ]] ||
  { echo "Invalid image reference; use an explicit tag or digest" >&2; exit 2; }
if [[ "$IMAGE" == *@* && ! "$IMAGE" =~ ^[^@]+@sha256:[0-9a-f]{64}$ ]]; then
  echo "Use a full sha256 digest" >&2; exit 2
fi
if [[ "$NS" == a4-kafka-bonus && "${A4_BONUS:-0}" != 1 ]]; then
  echo "Set A4_BONUS=1 for the dedicated bonus namespace" >&2; exit 2
fi
if [[ "${A4_BONUS:-0}" == 1 && "$NS" != a4-kafka-bonus ]]; then
  echo "Bonus requires namespace a4-kafka-bonus" >&2; exit 2
fi
case "$NS" in a4-*) ;; *) echo "Use a dedicated namespace beginning a4-" >&2; exit 2;; esac
case "$PROFILE" in a4-*) ;; *) echo "Use a dedicated Minikube profile beginning a4-" >&2; exit 2;; esac
k() { kubectl --context "$PROFILE" -n "$NS" "$@"; }
require_owned() {
  test "$(k get ns "$NS" -o jsonpath='{.metadata.labels.a4-owner}' 2>/dev/null)" = kafka-finance
}
render() {
  local y
  y=$(mktemp -d)
  cp kubernetes/*.yaml "$y/"
  if [[ ${1:-} == infra ]]; then
    sed -i 's/infra.yaml, apps.yaml/infra.yaml/' "$y/kustomization.yaml"
  fi
  if [[ ${A4_BONUS:-0} == 1 ]]; then
    cat bonus/kustomize-patches.yaml >> "$y/kustomization.yaml"
  fi
  sed -i '/^images:/,$ { /^images:/,/newTag:/d; }' "$y/kustomization.yaml"
  printf 'images:\n  - name: a4-finance\n    newName: "%s"\n' "${IMAGE%:*}" >> "$y/kustomization.yaml"
  if [[ "$IMAGE" == *@sha256:* ]]; then
    sed -i '/newName:/d' "$y/kustomization.yaml"
    printf '    newName: "%s"\n    digest: "%s"\n' "${IMAGE%@*}" "${IMAGE##*@}" >> "$y/kustomization.yaml"
  else
    printf '    newTag: "%s"\n' "${IMAGE##*:}" >> "$y/kustomization.yaml"
  fi
  kubectl kustomize "$y"
  rm -rf "$y"
}
case "${1:-}" in
  preflight)
    missing=0
    for tool in docker minikube kubectl python3 openssl; do
      command -v "$tool" || { echo "Missing: $tool" >&2; missing=1; }
    done
    [[ "$missing" == 0 ]] || exit 1
    docker info --format '{{.ServerVersion}}'
    minikube version
    kubectl version --client
    free -m
    df -h .
    minikube -p "$PROFILE" status || true
    if k get nodes -o name; then
      k get storageclass
      k get ns "$NS" --show-labels --ignore-not-found
    fi
    ;;
  cluster)
    minikube start -p "$PROFILE" --driver=docker --cpus="${A4_CPUS:-3}" --memory="${A4_MEMORY_MB:-4608}"
    ;;
  build) docker build -f docker/Dockerfile -t "$IMAGE" . ;;
  load) minikube -p "$PROFILE" image load --overwrite=true "$IMAGE" ;;
  render) render "${2:-}" ;;
  deploy)
    if ! k get ns "$NS" -o name --ignore-not-found | read -r _; then
      k create -f - <<YAML
apiVersion: v1
kind: Namespace
metadata:
  name: $NS
  labels:
    a4-owner: kafka-finance
YAML
    fi
    require_owned
    if ! k get secret a4-db -o name --ignore-not-found | read -r _; then
      pass=$(openssl rand -hex 24)
      {
        printf 'password=%s\n' "$pass"
        printf 'dsn=postgresql://finance:%s@postgres:5432/finance\n' "$pass"
      } | k create secret generic a4-db --from-env-file=/dev/stdin
      unset pass
    fi
    k create configmap a4-kafka-start --from-file=kubernetes/kafka-start.sh --dry-run=client -o yaml | k apply -f -
    render infra | k apply -f -
    for stateful in kafka postgres; do k rollout status "sts/$stateful" --timeout=240s; done
    # The same application image performs synchronous, restartable initialization.
    for job in migrate init-topic; do
      k delete job "a4-$job" --ignore-not-found --wait=true
      sed -e "s/BOOTSTRAP_ACTION/$job/g" -e "s|BOOTSTRAP_IMAGE|$IMAGE|g" \
        kubernetes/bootstrap-job.yaml | k create -f -
      k wait --for=condition=complete "job/a4-$job" --timeout=155s || { k logs "job/a4-$job"; exit 1; }
    done
    render | k apply -f -
    for app in producer analytics fraud; do k rollout status "deployment/$app" --timeout=180s; done
    ;;
  status) require_owned; k get deploy,sts,pods,svc,pvc,jobs -o wide ;;
  smoke) require_owned; printf '{}' | k exec -i deploy/producer -- python -m a4.toolkit state ;;
  publish)
    : "${A4_IMAGE:?Set a fully qualified Registry image tag and authenticate separately}"
    [[ "$IMAGE" == */*:* && "$IMAGE" != *@* ]]
    docker push "$IMAGE"
    docker pull "$IMAGE"
    docker image inspect --format '{{json .RepoDigests}}' "$IMAGE"
    ;;
  pause) require_owned; k scale deploy/producer deploy/analytics deploy/fraud sts/kafka sts/postgres --replicas=0 ;;
  *) printf '%s\n' 'preflight cluster build load render deploy status smoke publish pause'; exit 2 ;;
esac
