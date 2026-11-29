#!/usr/bin/env bash
# 6장 control 네임스페이스 — Gitea(Git 서버)와 Argo CD 를 세우고 fleet 저장소를 잇는다
#   H200 서버에서 실행한다(서버 사본: ~/cl-al-ops/control/)
#   Gitea 관리자 book 의 비밀번호는 처음 한 번 무작위로 만들어 Secret control/gitea-admin 에만 둔다
#   Argo CD 는 이 계정으로 http://gitea.control.svc:3000/book/fleet.git 을 읽는다
#   Gitea → Argo CD 웹훅을 걸어 push 가 곧바로 동기화를 부르게 한다(폴링은 30초 예비)
# 사용: ./install-control.sh          설치
#       ./install-control.sh delete   삭제(PVC 포함)
set -euo pipefail
cd "$(dirname "$0")"
export KUBECONFIG=~/.kube/cl-al-ops.yaml
NS=control
GITEA_USER=book

if [ "${1:-}" = delete ]; then
  kubectl delete -k argocd --ignore-not-found
  kubectl delete -f gitea.yaml --ignore-not-found
  kubectl delete ns $NS --ignore-not-found
  exit 0
fi

kubectl create ns $NS --dry-run=client -o yaml | kubectl apply -f -

# Gitea
kubectl apply -f gitea.yaml
kubectl -n $NS rollout status deploy/gitea --timeout=300s
if ! kubectl -n $NS get secret gitea-admin >/dev/null 2>&1; then
  PW=$(head -c 18 /dev/urandom | od -An -tx1 | tr -d ' \n')
  kubectl -n $NS exec deploy/gitea -- gitea admin user create --username $GITEA_USER --password "$PW" \
    --email book@cl-al-ops.local --admin --must-change-password=false
  kubectl -n $NS create secret generic gitea-admin --from-literal=username=$GITEA_USER --from-literal=password="$PW"
fi
PW=$(kubectl -n $NS get secret gitea-admin -o jsonpath='{.data.password}' | base64 -d)

# Argo CD
kubectl apply -k argocd --server-side --force-conflicts
for d in argocd-server argocd-repo-server argocd-redis argocd-applicationset-controller; do
  kubectl -n $NS rollout status deploy/$d --timeout=300s
done
kubectl -n $NS rollout status sts/argocd-application-controller --timeout=300s

# fleet 저장소와 웹훅: 서버 127.0.0.1:13000 으로 잠깐 port-forward 해서 Gitea API 를 부른다
kubectl -n $NS port-forward svc/gitea 13000:3000 >/dev/null 2>&1 &
PF=$!; trap 'kill $PF 2>/dev/null || true' EXIT
for _ in $(seq 1 20); do curl -fs http://127.0.0.1:13000/api/healthz >/dev/null && break; sleep 1; done
API=http://127.0.0.1:13000/api/v1
if ! curl -fs -u "$GITEA_USER:$PW" "$API/repos/$GITEA_USER/fleet" >/dev/null; then
  curl -fs -u "$GITEA_USER:$PW" -H 'Content-Type: application/json' -X POST "$API/user/repos" \
    -d '{"name":"fleet","private":true,"default_branch":"main","description":"CL·AL Ops 플릿 매니페스트(Argo CD 원본)"}' >/dev/null
  curl -fs -u "$GITEA_USER:$PW" -H 'Content-Type: application/json' -X POST "$API/repos/$GITEA_USER/fleet/hooks" \
    -d '{"type":"gitea","active":true,"events":["push"],"config":{"url":"http://argocd-server.control.svc/api/webhook","content_type":"json"}}' >/dev/null
fi

# Argo CD 저장소 자격 증명
kubectl -n $NS apply -f - <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: repo-fleet
  namespace: $NS
  labels:
    argocd.argoproj.io/secret-type: repository
stringData:
  type: git
  url: http://gitea.control.svc:3000/$GITEA_USER/fleet.git
  username: $GITEA_USER
  password: $PW
EOF
kubectl -n $NS get pods -o wide
