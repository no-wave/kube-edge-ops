#!/usr/bin/env bash
# 12장 hitl 네임스페이스: Teacher(Triton GPU) + Label Studio. 서버에서 실행한다(~/cl-al-ops/hitl/)
set -euo pipefail
cd "$(dirname "$0")"
export KUBECONFIG=~/.kube/cl-al-ops.yaml
kubectl apply -f teacher.yaml
# S3 키를 data 에서 hitl 로 복사한다(값은 출력하지 않는다)
kubectl -n data get secret s3-credentials -o json \
  | python3 -c "import json,sys;d=json.load(sys.stdin);d['metadata']={'name':'s3-credentials','namespace':'hitl'};print(json.dumps(d))" \
  | kubectl apply -f -
if ! kubectl -n hitl get secret label-studio-admin >/dev/null 2>&1; then
  kubectl -n hitl create secret generic label-studio-admin \
    --from-literal=username=book@cl-al-ops.local \
    --from-literal=password="$(openssl rand -hex 16)" \
    --from-literal=token="$(openssl rand -hex 20)"
fi
kubectl apply -f label-studio.yaml
kubectl -n hitl rollout status deploy/label-studio --timeout=600s
kubectl -n hitl rollout status deploy/teacher --timeout=1200s
