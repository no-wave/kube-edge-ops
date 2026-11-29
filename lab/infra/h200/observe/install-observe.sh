#!/usr/bin/env bash
# 7장 observe 네임스페이스 — 중앙 Prometheus·Alertmanager·드리프트 감시(Evidently)를 세운다. 18장 Grafana 대시보드도 여기서 올린다
#   H200 서버에서 실행한다(서버 사본: ~/cl-al-ops/observe/). 5장 data(Kafka)를 전제로 한다
#   엣지 Prometheus Agent 의 remote write 입구: 서버 127.0.0.1:19090 → serverlb → NodePort 30909 (SSH 터널로만 들어온다)
# 사용: ./install-observe.sh          설치
#       ./install-observe.sh delete   삭제(PVC 포함)
set -euo pipefail
cd "$(dirname "$0")"
export PATH=$HOME/.local/bin:$PATH
export KUBECONFIG=~/.kube/cl-al-ops.yaml
NS=observe

if [ "${1:-}" = delete ]; then
  kubectl delete -f grafana.yaml -f drift-monitor.yaml -f alertmanager.yaml -f prometheus.yaml --ignore-not-found
  kubectl delete ns $NS --ignore-not-found
  exit 0
fi

kubectl create ns $NS --dry-run=client -o yaml | kubectl apply -f -

# 드리프트 감시 이미지(서버에서 빌드해 k3d 에 넣는다)
docker build -q -t cl-al-ops/drift-monitor:0.1.0 ~/cl-al-ops/apps/drift-monitor >/dev/null
k3d image import -c cl-al-ops cl-al-ops/drift-monitor:0.1.0 >/dev/null

kubectl apply -f prometheus.yaml -f alertmanager.yaml -f drift-monitor.yaml
# 설정만 바뀐 경우 다시 읽게 한다(ConfigMap 반영에는 kubelet 동기화 주기만큼 걸린다)
kubectl -n $NS rollout restart deploy/drift-monitor >/dev/null
for d in prometheus alertmanager drift-monitor; do kubectl -n $NS rollout status deploy/$d --timeout=300s; done

# 18장 Grafana — 관리자 비밀번호는 처음 한 번 만들어 Secret 에만 둔다. 대시보드 JSON 은 Mac 에서
#   python lab/code/ch18/dashboard.py > fleet.json 로 만들어 이 폴더에 복사해 둔다
kubectl -n $NS get secret grafana-admin >/dev/null 2>&1 || \
  kubectl -n $NS create secret generic grafana-admin --from-literal=password="$(openssl rand -hex 16)" >/dev/null
if [ -f fleet.json ]; then
  kubectl -n $NS create configmap fleet-dashboard --from-file=fleet.json=fleet.json --dry-run=client -o yaml | kubectl apply -f -
fi
kubectl apply -f grafana.yaml
kubectl -n $NS rollout status deploy/grafana --timeout=300s

if ! docker port k3d-cl-al-ops-serverlb | grep -q '30909'; then
  k3d node edit k3d-cl-al-ops-serverlb --port-add 127.0.0.1:19090:30909
fi
docker port k3d-cl-al-ops-serverlb
kubectl -n $NS get pods -o wide
