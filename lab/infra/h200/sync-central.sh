#!/usr/bin/env bash
# Mac 의 lab/ 에서 중앙 서버 ~/cl-al-ops/ 로 사본을 보낸다(up-central.sh 와 장별 설치 스크립트가 이 사본에서 돈다)
#   lab/infra/h200/*  → ~/cl-al-ops/        (k3d/, kubeedge/, data/, control/, registry/, observe/, trainer/, judge/, …)
#   lab/apps/*        → ~/cl-al-ops/apps/   (서버에서 빌드하는 중앙 이미지의 빌드 맥락)
#   lab/code/ch11/*   → ~/cl-al-ops/ch11/   (EuroSAT 준비·학생 학습 Job 의 코드)
# 서버 접속 이름은 CENTRAL_HOST(기본 h200, ~/.ssh/config 의 Host 이름)다
# 사용: lab/infra/h200/sync-central.sh            보내기
#       lab/infra/h200/sync-central.sh --dry-run  보낼 목록만 보기
set -euo pipefail
LAB=$(cd "$(dirname "$0")/../.." && pwd)
HOST=${CENTRAL_HOST:-h200}
OPTS=(-az --exclude __pycache__ --exclude '*.pyc' --exclude .venv --exclude 'camera-sim/data/' "$@")
ssh "$HOST" 'mkdir -p ~/cl-al-ops/apps ~/cl-al-ops/ch11'
rsync "${OPTS[@]}" --exclude sync-central.sh "$LAB/infra/h200/" "$HOST:cl-al-ops/"
rsync "${OPTS[@]}" "$LAB/apps/" "$HOST:cl-al-ops/apps/"
rsync "${OPTS[@]}" "$LAB/code/ch11/" "$HOST:cl-al-ops/ch11/"
ssh "$HOST" 'chmod +x ~/cl-al-ops/*.sh ~/cl-al-ops/*/*.sh 2>/dev/null || true'
echo "보냈다: $HOST:~/cl-al-ops/"
