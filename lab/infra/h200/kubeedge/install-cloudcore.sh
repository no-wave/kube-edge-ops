#!/usr/bin/env bash
# 중앙 클러스터 cl-al-ops 에 KubeEdge CloudCore v1.23.1 을 설치한다
#   CloudCore 는 hostNetwork 라 k3d 서버 노드 컨테이너의 10000~10004 에 뜬다
#   k3d serverlb 에 포트를 더해 서버 호스트의 127.0.0.1 에만 연다(공인 IP 에 열지 않는다)
#   Mac 의 엣지는 SSH 터널(ssh -L)로 Mac 127.0.0.1 에 끌어온 뒤 host.docker.internal 로 붙는다
#   그래서 인증서 SAN 에 127.0.0.1 과 host.docker.internal 을 넣는다
set -euo pipefail
export PATH=$HOME/.local/bin:$PATH
export KUBECONFIG=$HOME/.kube/cl-al-ops.yaml
KE_VER=v1.23.1
CLUSTER=cl-al-ops

keadm init \
  --kubeedge-version="$KE_VER" \
  --kube-config="$KUBECONFIG" \
  --advertise-address=127.0.0.1 \
  --set "cloudCore.modules.cloudHub.dnsNames[0]=host.docker.internal" \
  --set "cloudCore.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].key=node-role.kubernetes.io/control-plane" \
  --set "cloudCore.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution.nodeSelectorTerms[0].matchExpressions[0].operator=Exists"

kubectl -n kubeedge rollout status deploy/cloudcore --timeout=300s
kubectl -n kubeedge get pods -o wide

# 엣지 → 클라우드: 10000(cloudHub websocket), 10002(인증서 발급), 10004(스트림 터널)
for p in 10000 10002 10004; do
  k3d node edit "k3d-${CLUSTER}-serverlb" --port-add "127.0.0.1:${p}:${p}"
done
docker ps --filter "name=k3d-${CLUSTER}-serverlb" --format '{{.Ports}}'
