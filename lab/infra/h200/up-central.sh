#!/usr/bin/env bash
# H200 서버에서 중앙 클러스터 cl-al-ops 를 처음부터 세운다
#   1) k3d 서버 노드  2) GPU agent 노드  3) NVIDIA device plugin  4) KubeEdge CloudCore
#   5) data 네임스페이스(Kafka·S3·Qdrant·중앙 MQTT)와 적재 앱(5장)
#   6) control(Gitea·Argo CD), registry(Zot·MLflow) 네임스페이스(6장)
#   7) observe(Prometheus·Alertmanager·드리프트 감시·18장 Grafana), control 에 Argo Workflows·Argo Events 트리거(7장)
#   8) Kubeflow Trainer(4장), 9장 지연 라벨 적재, 11장 비전 후보 큐, 12장 hitl, 13·17장 train-eval 워크플로,
#      15장 judge(vLLM judge·KEDA·L1 워커), 16장 vllm-slm
# 서버의 ~/cl-al-ops 에 k3d/, kubeedge/, data/, control/, registry/, observe/, apps/ingest/, apps/mlflow/, apps/drift-monitor/ 가 있어야 한다(Mac 의 lab/infra/h200·lab/apps 사본)
# 사용: ./up-central.sh          생성
#       ./up-central.sh delete   전부 삭제
set -euo pipefail
export PATH=$HOME/.local/bin:$PATH
export KUBECONFIG=$HOME/.kube/cl-al-ops.yaml
ROOT=$HOME/cl-al-ops
CLUSTER=cl-al-ops

if [ "${1:-}" = delete ]; then
  docker rm -f "k3d-${CLUSTER}-gpu-0" >/dev/null 2>&1 || true
  k3d cluster delete "$CLUSTER"
  rm -f "$KUBECONFIG"
  exit 0
fi

cd "$ROOT/k3d"
k3d cluster create --config cluster.yaml
k3d kubeconfig get "$CLUSTER" > "$KUBECONFIG"; chmod 600 "$KUBECONFIG"
docker build -q -f Dockerfile.gpu-node -t cl-al-ops/k3s-gpu:v1.32.13-k3s1 . >/dev/null
./join-gpu-agent.sh
[ -f gpus.env ] && . ./gpus.env
sed "s|\${GPU_UUIDS}|${GPU_UUIDS:?gpus.env 가 없다}|" nvidia-device-plugin.yaml | kubectl apply -f -
kubectl -n kube-system rollout status ds/nvidia-device-plugin-daemonset --timeout=240s

cd "$ROOT/kubeedge"
./install-cloudcore.sh

cd "$ROOT/data"
./install-data.sh
cd "$ROOT/apps/ingest"
docker build -q -t cl-al-ops/ingest:0.1.0 . >/dev/null
k3d image import -c "$CLUSTER" cl-al-ops/ingest:0.1.0
kubectl apply -f ingest.yaml
kubectl -n data rollout status deploy/ingest --timeout=180s

"$ROOT/control/install-control.sh"
"$ROOT/registry/install-registry.sh"
"$ROOT/observe/install-observe.sh"
"$ROOT/control/install-trigger.sh"

# 8단계 — 4~17장 뒤에 더한 것. 이미지는 서버에서 빌드해 k3d 에 넣는다(앱 소스는 ~/cl-al-ops/apps/)
"$ROOT/trainer/install-trainer.sh"
kubectl apply -f "$ROOT/data/ingest-labeled.yaml"
docker build -q -t cl-al-ops/label-queue:0.1.0 "$ROOT/apps/label-queue" >/dev/null
k3d image import -c "$CLUSTER" cl-al-ops/label-queue:0.1.0
kubectl apply -f "$ROOT/data/vision-queue.yaml"
docker build -q -t cl-al-ops/autolabel:0.1.0 "$ROOT/apps/autolabel" >/dev/null
k3d image import -c "$CLUSTER" cl-al-ops/autolabel:0.1.0
"$ROOT/hitl/install-hitl.sh"
"$ROOT/judge/install-judge.sh"          # vLLM judge(GPU 1장)·KEDA·Kafka 토픽·L1 워커, judge 이미지 빌드 포함
# train-eval 의 Gitea 계정(gitea-bot)은 control/gitea-admin 사본이다(값은 출력하지 않는다)
kubectl -n control get secret gitea-admin -o json \
  | python3 -c "import json,sys;d=json.load(sys.stdin);d['metadata']={'name':'gitea-bot','namespace':'train-eval'};print(json.dumps(d))" \
  | kubectl apply -f -
kubectl apply -f "$ROOT/train-eval/vision-retrain.yaml" -f "$ROOT/train-eval/experience-update.yaml"
# 16장 SLM 가중치는 gpu-0 노드 안 hostPath 에 있다. 노드를 다시 만들었으면 서버의 HF 캐시에서 다시 넣는다
#   tar -ch -C <HF 캐시의 Qwen3.5-4B 스냅샷> . | docker exec -i k3d-cl-al-ops-gpu-0 tar -x -C /var/lib/cl-al-ops/models --one-top-level=qwen3.5-4b
kubectl apply -f "$ROOT/llm/vllm-slm.yaml"
kubectl get nodes -o wide
