#!/usr/bin/env bash
# Mac 에서 빌드한 이미지를 중앙 Zot 에 올린다
#   Docker Desktop 데몬은 VM 안에 있어 Mac 의 127.0.0.1:15000(SSH 터널)에 닿지 않는다
#   그래서 docker save 로 OCI 레이아웃을 꺼내 oras cp 로 터널 너머에 올린다(Docker Desktop 설정은 바꾸지 않는다)
# 사용: lab/apps/push-image.sh <로컬 이미지> <Zot 레포:태그>
#   예: lab/apps/push-image.sh cl-al-ops/model-agent:0.2.0 apps/model-agent:0.2.0
set -euo pipefail
SRC=$1; DST=$2
export KUBECONFIG=~/.kube/cl-al-ops.yaml
W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
docker save "$SRC" | tar -x -C "$W"
TAG=$(python3 -c "import json,sys;m=json.load(open('$W/index.json'))['manifests'][0];print(m.get('annotations',{}).get('org.opencontainers.image.ref.name',''))")
PW=$(kubectl -n registry get secret zot-auth -o jsonpath='{.data.password}' | base64 -d)
~/.local/bin/oras cp --from-oci-layout "$W${TAG:+:$TAG}" "127.0.0.1:15000/$DST" --to-plain-http --to-username book --to-password "$PW"
