#!/usr/bin/env bash
# 7장 트리거 — Argo Workflows·Argo Events 를 control 네임스페이스에 넣고 드리프트 → 재학습 요청 경로를 잇는다
#   H200 서버에서 실행한다(서버 사본: ~/cl-al-ops/control/). 6장 control 과 7장 observe 를 전제로 한다
# 사용: ./install-trigger.sh          설치
#       ./install-trigger.sh delete   삭제
set -euo pipefail
cd "$(dirname "$0")"
export KUBECONFIG=~/.kube/cl-al-ops.yaml
NS=control

if [ "${1:-}" = delete ]; then
  kubectl delete -f trigger.yaml --ignore-not-found
  kubectl delete -k argo-events --ignore-not-found
  kubectl delete -k argo-workflows --ignore-not-found
  exit 0
fi

kubectl create ns train-eval --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -k argo-workflows --server-side --force-conflicts
kubectl apply -k argo-events --server-side --force-conflicts
kubectl -n $NS rollout status deploy/workflow-controller --timeout=300s
kubectl -n $NS rollout status deploy/argo-server --timeout=300s
kubectl -n $NS rollout status deploy/controller-manager --timeout=300s

kubectl apply -f trigger.yaml
kubectl -n $NS wait eventbus/default --for=condition=Deployed --timeout=300s
for k in eventsource/drift sensor/drift-retrain; do
  kubectl -n $NS wait $k --for=condition=Deployed --timeout=300s
done
kubectl -n $NS get pods -l 'eventbus-name in (default)' -o wide
kubectl -n $NS get pods -l 'eventsource-name in (drift)' -o wide
kubectl -n $NS get pods -l 'sensor-name in (drift-retrain)' -o wide
