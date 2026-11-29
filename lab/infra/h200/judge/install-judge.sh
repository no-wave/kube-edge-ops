#!/usr/bin/env bash
# 15장 검증 계단 중앙 쪽 — KEDA, Kafka 토픽, L1 judge 워커(KEDA ScaledObject)를 세운다
#   H200 서버에서 실행한다(서버 사본: ~/cl-al-ops/judge/, 이미지 빌드 맥락: ~/cl-al-ops/apps/judge/)
#   Mac 에서 lab/infra/h200/judge/sync-judge.sh 로 두 폴더를 올린 뒤 돌린다
#   전제: 5장 data(Kafka bus), 4장 train-eval/vllm-judge(vLLM v0.32.0, GPU 1장)
# 사용: ./install-judge.sh          설치
#       ./install-judge.sh delete   삭제(KEDA 포함. 토픽은 남긴다)
set -euo pipefail
cd "$(dirname "$0")"
export PATH=$HOME/.local/bin:$PATH
export KUBECONFIG=~/.kube/cl-al-ops.yaml
KEDA_VERSION=2.19.0
IMG=cl-al-ops/judge:0.1.0

if [ "${1:-}" = delete ]; then
  kubectl delete -f judge-worker.yaml --ignore-not-found
  helm -n keda uninstall keda || true
  kubectl delete ns keda --ignore-not-found
  exit 0
fi

# 1) KEDA
helm repo add kedacore https://kedacore.github.io/charts >/dev/null 2>&1 || true
helm repo update kedacore >/dev/null
helm upgrade --install keda kedacore/keda -n keda --create-namespace --version "$KEDA_VERSION" -f keda-values.yaml --wait --timeout 5m

# 2) 토픽(data 네임스페이스에 새로 더한다)
kubectl apply -f kafka-topics.yaml
for t in llm-judge-requests llm-judge-results llm-hitl-queue; do
  kubectl -n data wait kafkatopic/$t --for=condition=Ready --timeout=120s
done

# 3) 이미지(서버에서 빌드해 k3d 에 넣는다). 워커는 server-0 에서 돌고, 계단 실행 Job 도 같은 이미지를 쓴다
docker build -q -t "$IMG" ~/cl-al-ops/apps/judge >/dev/null
k3d image import -c cl-al-ops "$IMG" >/dev/null

# 4) 워커 + ScaledObject
kubectl apply -f judge-worker.yaml
kubectl -n train-eval rollout restart deploy/l1-judge-worker >/dev/null 2>&1 || true
kubectl -n train-eval get scaledobject; kubectl -n train-eval get deploy l1-judge-worker vllm-judge
