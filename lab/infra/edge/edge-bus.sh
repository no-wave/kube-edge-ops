#!/usr/bin/env bash
# 엣지 데이터 버스(NanoMQ + 중앙 브리지)를 사이트에 올린다. Mac 에서 실행한다(터널이 열려 있어야 한다)
#   keadm 이 깐 edge-eclipse-mosquitto(hostNetwork 1883)와 포트가 겹치므로 먼저 지운다
#   EdgeCore 의 eventBus 는 내부 브로커(mqttMode 0)를 그대로 쓴다. 장치 연동(DMI)을 쓰는 장에서 다시 본다
# 사용: ./edge-bus.sh up site-a|site-b      ./edge-bus.sh down site-a|site-b
set -euo pipefail
cd "$(dirname "$0")/k8s/bus"
export KUBECONFIG=~/.kube/cl-al-ops.yaml
CMD=${1:?up|down}; SITE=${2:?site-a|site-b}
case $CMD in
  up)
    kubectl -n kubeedge delete ds edge-eclipse-mosquitto --ignore-not-found
    kubectl apply -f base/namespace.yaml
    sed "s/SITE/$SITE/g" base/nanomq.conf.tmpl > "overlays/$SITE/nanomq.conf"
    kubectl apply -k "overlays/$SITE"
    kubectl -n edge rollout status "deploy/edge-mqtt-$SITE" --timeout=300s ;;
  down) kubectl delete -k "overlays/$SITE" --ignore-not-found ;;
esac
