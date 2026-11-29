#!/usr/bin/env bash
# 6장 registry 네임스페이스 — Zot(OCI 레지스트리)와 MLflow 를 세우고 중앙 노드의 containerd 미러를 잇는다
#   H200 서버에서 실행한다(서버 사본: ~/cl-al-ops/registry/). 5장 data 네임스페이스(SeaweedFS)를 전제로 한다
#   Zot 쓰기 계정 book 의 비밀번호는 처음 한 번 무작위로 만들어 Secret registry/zot-auth 에만 둔다
# 사용: ./install-registry.sh          설치
#       ./install-registry.sh delete   삭제(PVC 포함)
set -euo pipefail
cd "$(dirname "$0")"
export PATH=$HOME/.local/bin:$PATH
export KUBECONFIG=~/.kube/cl-al-ops.yaml
NS=registry
NODES=(k3d-cl-al-ops-server-0 k3d-cl-al-ops-gpu-0)

if [ "${1:-}" = delete ]; then
  kubectl delete -f mlflow.yaml -f zot.yaml --ignore-not-found
  kubectl delete ns $NS --ignore-not-found
  exit 0
fi

kubectl create ns $NS --dry-run=client -o yaml | kubectl apply -f -

# Zot 쓰기 계정(htpasswd 는 bcrypt)
if ! kubectl -n $NS get secret zot-auth >/dev/null 2>&1; then
  PW=$(head -c 18 /dev/urandom | od -An -tx1 | tr -d ' \n')
  HT=$(docker run --rm httpd:2.4-alpine htpasswd -nbB book "$PW")
  kubectl -n $NS create secret generic zot-auth --from-literal=username=book \
    --from-literal=password="$PW" --from-literal=htpasswd="$HT"
fi

# MLflow 가 쓸 S3 키를 data 네임스페이스에서 복사하고 버킷 mlflow 를 만든다
kubectl -n data get secret s3-credentials -o json \
  | python3 -c "import json,sys;d=json.load(sys.stdin);m=d['metadata'];[m.pop(k,None) for k in ('namespace','uid','resourceVersion','creationTimestamp','managedFields','ownerReferences')];print(json.dumps(d))" \
  | kubectl -n $NS apply -f -
kubectl -n data exec deploy/ingest -- python -c "
import boto3,os
s3=boto3.client('s3',endpoint_url=os.environ['S3_ENDPOINT'],region_name='us-east-1')
names=[b['Name'] for b in s3.list_buckets().get('Buckets',[])]
'mlflow' in names or s3.create_bucket(Bucket='mlflow'); print('bucket mlflow ok')"

# MLflow 이미지(서버에서 빌드해 k3d 에 넣는다)
docker build -q -t cl-al-ops/mlflow:3.18.0 ~/cl-al-ops/apps/mlflow >/dev/null
k3d image import -c cl-al-ops cl-al-ops/mlflow:3.18.0 >/dev/null

kubectl apply -f zot.yaml -f mlflow.yaml
kubectl -n $NS rollout status deploy/zot --timeout=300s
kubectl -n $NS rollout status deploy/mlflow --timeout=300s

# 중앙 노드 containerd 미러: registries.yaml 을 넣고 노드를 다시 띄운다(바뀐 경우만)
for n in "${NODES[@]}"; do
  if ! docker exec "$n" cmp -s /etc/rancher/k3s/registries.yaml - < registries.yaml 2>/dev/null; then
    docker exec "$n" mkdir -p /etc/rancher/k3s
    docker cp registries.yaml "$n:/etc/rancher/k3s/registries.yaml"
    docker restart "$n" >/dev/null
    echo "$n 미러 설정 반영(재시작)"
  fi
done
kubectl wait --for=condition=Ready node/k3d-cl-al-ops-server-0 node/k3d-cl-al-ops-gpu-0 --timeout=300s

# Mac·엣지 미러가 쓰는 입구: 서버 127.0.0.1:15000 → serverlb → NodePort 30500 (SSH 터널로만 들어온다)
if ! docker port k3d-cl-al-ops-serverlb | grep -q '30500'; then
  k3d node edit k3d-cl-al-ops-serverlb --port-add 127.0.0.1:15000:30500
fi
docker port k3d-cl-al-ops-serverlb
kubectl -n $NS get pods -o wide
