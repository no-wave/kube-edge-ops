#!/usr/bin/env bash
# 5장 중앙 data 네임스페이스 — Kafka(Strimzi)·SeaweedFS S3·Qdrant·중앙 MQTT 를 세운다
#   H200 서버에서 실행한다(서버 사본: ~/cl-al-ops/data/). up-central.sh 가 끝난 클러스터를 전제로 한다
#   S3 접근 키는 처음 한 번 무작위로 만들어 Secret 에만 둔다. 다시 돌려도 기존 키를 유지한다
# 사용: ./install-data.sh          설치
#       ./install-data.sh delete   삭제(PVC 포함)
set -euo pipefail
cd "$(dirname "$0")"
export KUBECONFIG=~/.kube/cl-al-ops.yaml
NS=data
STRIMZI=1.3.1
STRIMZI_SHA256=557c1452cbf58f80714858b25203cb644de5b15edb1e9adf6bf7fcf8b22a1931
CENTRAL_NODE=k3d-cl-al-ops-server-0

if [ "${1:-}" = delete ]; then
  kubectl -n $NS delete -f mqtt-central.yaml -f qdrant.yaml -f seaweedfs.yaml -f kafka.yaml --ignore-not-found
  kubectl -n $NS delete pvc --all --ignore-not-found
  kubectl delete -f "strimzi-$STRIMZI.yaml" --ignore-not-found 2>/dev/null || true
  kubectl delete ns $NS --ignore-not-found
  exit 0
fi

# 중앙 워크로드는 이 라벨로 server-0 에 고정한다(GPU 노드 gpu-0 에 상태 있는 서비스를 두지 않으려고)
kubectl label node $CENTRAL_NODE cl-al-ops/role=central --overwrite
kubectl create ns $NS --dry-run=client -o yaml | kubectl apply -f -

# Strimzi 운영자: 네임스페이스를 data 로 바꾸고 server-0 에 고정해 적용한다
if [ ! -f "strimzi-$STRIMZI.yaml" ]; then
  curl -fsSL -o "strimzi-$STRIMZI.yaml" \
    "https://github.com/strimzi/strimzi-kafka-operator/releases/download/$STRIMZI/strimzi-cluster-operator-$STRIMZI.yaml"
fi
echo "$STRIMZI_SHA256  strimzi-$STRIMZI.yaml" | sha256sum -c -
sed -e "s/namespace: myproject/namespace: $NS/" \
    -e 's/^\( *\)serviceAccountName: strimzi-cluster-operator$/&\n\1nodeSelector: {cl-al-ops\/role: central}/' \
    "strimzi-$STRIMZI.yaml" | kubectl -n $NS apply --server-side -f -
kubectl -n $NS rollout status deploy/strimzi-cluster-operator --timeout=300s

# S3 접근 키(처음 한 번만 만든다)
if ! kubectl -n $NS get secret s3-credentials >/dev/null 2>&1; then
  AK=$(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')
  SK=$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')
  S3JSON=$(printf '{"identities":[{"name":"book","credentials":[{"accessKey":"%s","secretKey":"%s"}],"actions":["Admin","Read","Write","List","Tagging"]}]}' "$AK" "$SK")
  kubectl -n $NS create secret generic s3-credentials \
    --from-literal=AWS_ACCESS_KEY_ID="$AK" --from-literal=AWS_SECRET_ACCESS_KEY="$SK" \
    --from-literal=s3.json="$S3JSON"
fi

kubectl apply -f kafka.yaml -f seaweedfs.yaml -f qdrant.yaml -f mqtt-central.yaml
kubectl -n $NS wait kafka/bus --for=condition=Ready --timeout=600s
kubectl -n $NS rollout status deploy/seaweedfs --timeout=300s
kubectl -n $NS rollout status sts/qdrant --timeout=300s
kubectl -n $NS rollout status deploy/mqtt-central --timeout=300s

# 엣지 브리지 입구: 서버 127.0.0.1:11883 → serverlb → NodePort 31883 (SSH 터널로만 들어온다)
if ! docker port k3d-cl-al-ops-serverlb | grep -q '31883'; then
  ~/.local/bin/k3d node edit k3d-cl-al-ops-serverlb --port-add 127.0.0.1:11883:31883
fi
docker port k3d-cl-al-ops-serverlb
kubectl -n $NS get pods -o wide
