#!/usr/bin/env bash
# 카메라 sim 이미지에 넣을 스트림 npz 를 중앙 S3 에서 받는다(11장). 받은 파일은 저장소에 넣지 않는다(.gitignore)
#   전제: kubectl -n data port-forward svc/s3 18333:8333 이 떠 있다. S3 키는 Secret 에서 읽어 환경 변수로만 넘긴다
set -euo pipefail
cd "$(dirname "$0")/../.."
export KUBECONFIG=~/.kube/cl-al-ops.yaml
AWS_ACCESS_KEY_ID=$(kubectl -n data get secret s3-credentials -o jsonpath='{.data.AWS_ACCESS_KEY_ID}' | base64 -d)
AWS_SECRET_ACCESS_KEY=$(kubectl -n data get secret s3-credentials -o jsonpath='{.data.AWS_SECRET_ACCESS_KEY}' | base64 -d)
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
mkdir -p apps/camera-sim/data
.venv/bin/python - <<'PY'
import boto3
s3 = boto3.client("s3", endpoint_url="http://127.0.0.1:18333", region_name="us-east-1")
for site in ("site-a", "site-b"):
    s3.download_file("datasets", f"eurosat/v1/stream-{site}.npz", f"apps/camera-sim/data/stream-{site}.npz")
    print("받음", site)
PY
ls -la apps/camera-sim/data
