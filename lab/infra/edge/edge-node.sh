#!/usr/bin/env bash
# Mac 에서 엣지 노드(site-a, site-b)를 띄우고 지운다
#   사이트마다 Docker 네트워크를 따로 둔다. 망 단절 실습은 그 네트워크를 끊어서 재현한다
#   가입 토큰은 파일에 남기지 않고 실행할 때마다 서버에서 받아 온다
# 사용: ./edge-node.sh up <site>     예: ./edge-node.sh up site-a
#       ./edge-node.sh down <site>
#       ./edge-node.sh cut <site> | heal <site>   망 단절·복구
set -euo pipefail
cd "$(dirname "$0")"
IMAGE=cl-al-ops/edgecore:v1.23.1
CMD=${1:?up|down|cut|heal}
SITE=${2:?site-a|site-b}
NAME=kubeedge-${SITE}
NET=edge-${SITE}
case "$SITE" in
  site-a) POD_CIDR=10.88.0.0/16 ;;
  site-b) POD_CIDR=10.89.0.0/16 ;;
  *) echo "모르는 사이트: $SITE"; exit 1 ;;
esac

case "$CMD" in
  up)
    ./tunnel.sh up >/dev/null
    docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
    TOKEN=$(ssh -o BatchMode=yes h200 'PATH=$HOME/.local/bin:$PATH keadm gettoken --kube-config=$HOME/.kube/cl-al-ops.yaml 2>/dev/null')
    docker run -d --name "$NAME" --hostname "$SITE" \
      --network "$NET" --privileged --cgroupns private \
      --restart unless-stopped \
      -e NODE_NAME="$SITE" -e CLOUD_HOST=host.docker.internal \
      -e EDGE_TOKEN="$TOKEN" -e POD_CIDR="$POD_CIDR" \
      -e NODE_LABELS="cl-al-ops/role=edge" \
      -v "${NAME}-containerd:/var/lib/containerd" \
      "$IMAGE" >/dev/null
    echo "$NAME 시작. 노드 등록을 기다린다"
    # 엣지 노드에는 taint 를 붙여 중앙 워크로드가 올라오지 않게 한다(6장부터).
    # 엣지에 올릴 파드는 toleration node-role.kubernetes.io/edge 를 준다
    for _ in $(seq 1 60); do
      KUBECONFIG=~/.kube/cl-al-ops.yaml kubectl get node "$SITE" >/dev/null 2>&1 && break; sleep 2
    done
    KUBECONFIG=~/.kube/cl-al-ops.yaml kubectl taint node "$SITE" node-role.kubernetes.io/edge=:NoSchedule --overwrite
    ;;
  down)
    docker rm -f "$NAME" >/dev/null 2>&1 || true
    docker volume rm "${NAME}-containerd" >/dev/null 2>&1 || true
    # 노드를 지워도 그 노드에 묶인 파드 객체는 남는다. 같은 이름으로 다시 가입하면 CloudCore 가 그 파드를
    # 새 엣지에 내려보내지 않아 아무것도 뜨지 않으므로 함께 지운다(컨트롤러가 다시 만든다)
    export KUBECONFIG=~/.kube/cl-al-ops.yaml
    kubectl delete node "$SITE" --ignore-not-found
    kubectl get pods -A --field-selector spec.nodeName="$SITE" \
      -o jsonpath='{range .items[*]}{.metadata.namespace} {.metadata.name}{"\n"}{end}' \
      | while read -r ns p; do kubectl -n "$ns" delete pod "$p" --force --grace-period=0; done
    ;;
  cut)  docker network disconnect "$NET" "$NAME"; echo "$SITE 망 단절" ;;
  heal) docker network connect "$NET" "$NAME"; echo "$SITE 망 복구" ;;
esac
