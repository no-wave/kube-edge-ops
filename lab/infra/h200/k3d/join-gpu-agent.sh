#!/usr/bin/env bash
# k3d 클러스터 cl-al-ops 에 GPU agent 노드를 붙인다
#   GPU 는 Docker 내장 CDI(/etc/cdi/nvidia.yaml, kind nvidia.com/gpu)로 UUID 를 지정해 넘긴다
#   책용 GPU 4장(2026-11-26 기준 nvidia-smi 4~7번)이다. 번호는 바뀔 수 있으니 UUID 로 고정한다
#   이 노드의 기본 런타임은 nvidia 다. Kubeflow Trainer 의 runtimePatches 로는 runtimeClassName 을 줄 수 없어서다
#   (nvidia 런타임은 GPU 를 요청하지 않은 컨테이너에는 runc 처럼 동작한다)
#   taint nvidia.com/gpu=present:NoSchedule 를 붙여 GPU 를 쓰지 않는 파드는 server-0 으로 보낸다(6장부터).
#   이 노드를 다시 만들면 노드 안 local-path PVC 가 사라지므로 Git·레지스트리 같은 상태는 여기 두지 않는다
# 사용: ./join-gpu-agent.sh            노드 생성
#       ./join-gpu-agent.sh delete     노드 삭제
set -euo pipefail

CLUSTER=cl-al-ops
NODE=k3d-${CLUSTER}-gpu-0
IMAGE=cl-al-ops/k3s-gpu:v1.32.13-k3s1
SERVER=k3d-${CLUSTER}-server-0
# 넘길 GPU UUID 는 같은 폴더의 gpus.env(GPU_UUIDS=쉼표로 구분, 저장소에 넣지 않는다)나 환경 변수 GPU_UUIDS 로 준다
#   nvidia-smi -L 로 UUID 를 보고 gpus.env.example 을 gpus.env 로 복사해 채운다
HERE=$(cd "$(dirname "$0")" && pwd)
if [ -z "${GPU_UUIDS:-}" ] && [ -f "$HERE/gpus.env" ]; then . "$HERE/gpus.env"; fi
: "${GPU_UUIDS:?GPU_UUIDS 가 없다. $HERE/gpus.env 를 만든다(gpus.env.example 참고)}"
IFS=, read -r -a GPUS <<< "$GPU_UUIDS"

if [ "${1:-}" = delete ]; then
  docker rm -f "$NODE" >/dev/null 2>&1 || true
  KUBECONFIG=~/.kube/${CLUSTER}.yaml kubectl delete node "$NODE" --ignore-not-found
  # 같은 이름으로 다시 붙일 때 "Node password rejected" 가 나지 않게 노드 비밀번호도 지운다
  KUBECONFIG=~/.kube/${CLUSTER}.yaml kubectl -n kube-system delete secret "${NODE}.node-password.k3s" --ignore-not-found
  exit 0
fi

TOKEN=$(docker exec "$SERVER" cat /var/lib/rancher/k3s/server/token)
DEV_ARGS=()
for g in "${GPUS[@]}"; do DEV_ARGS+=(--device "nvidia.com/gpu=$g"); done

docker run -d --name "$NODE" --hostname "$NODE" \
  --network "k3d-${CLUSTER}" \
  --privileged --restart unless-stopped \
  --tmpfs /run --tmpfs /var/run \
  -v "$HOME/cl-al-ops/registry/registries.yaml:/etc/rancher/k3s/registries.yaml:ro" \
  "${DEV_ARGS[@]}" \
  -e K3S_URL="https://${SERVER}:6443" \
  -e K3S_TOKEN="$TOKEN" \
  "$IMAGE" agent \
  --default-runtime nvidia \
  --node-label cl-al-ops/role=gpu \
  --node-label nvidia.com/gpu.present=true \
  --node-taint nvidia.com/gpu=present:NoSchedule

echo "$NODE 시작. 노드 등록을 기다린다"
for _ in $(seq 1 60); do
  if KUBECONFIG=~/.kube/${CLUSTER}.yaml kubectl get node "$NODE" >/dev/null 2>&1; then break; fi
  sleep 2
done
KUBECONFIG=~/.kube/${CLUSTER}.yaml kubectl wait --for=condition=Ready "node/$NODE" --timeout=120s
docker exec "$NODE" nvidia-smi -L
docker exec "$NODE" grep -A2 'runtimes.\?"*nvidia' /var/lib/rancher/k3s/agent/etc/containerd/config.toml | head -5 || true
