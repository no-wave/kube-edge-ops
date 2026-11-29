#!/usr/bin/env bash
# Mac → H200 서버: 15장 설치 파일과 이미지 빌드 맥락을 올린다
#   ~/cl-al-ops/judge/       ← lab/infra/h200/judge/
#   ~/cl-al-ops/apps/judge/  ← lab/apps/judge/ + lab/code/ch15/{tasks,ladder_run}.py
# 사용: lab/infra/h200/judge/sync-judge.sh [install]   (install 을 주면 서버에서 install-judge.sh 까지 돈다)
set -euo pipefail
LAB=$(cd "$(dirname "$0")/../../.." && pwd)
ssh h200 'mkdir -p ~/cl-al-ops/judge ~/cl-al-ops/apps/judge'
scp -q "$LAB"/infra/h200/judge/* h200:cl-al-ops/judge/
scp -q "$LAB"/apps/judge/{Dockerfile,l0.py,l1.py,worker.py} "$LAB"/code/ch15/{tasks.py,ladder_run.py} h200:cl-al-ops/apps/judge/
ssh h200 'chmod +x ~/cl-al-ops/judge/*.sh'
if [ "${1:-}" = install ]; then ssh h200 '~/cl-al-ops/judge/install-judge.sh'; fi
