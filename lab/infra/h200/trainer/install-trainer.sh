#!/usr/bin/env bash
# 4장 Kubeflow Trainer v2.4.0(JobSet 포함) 설치. 서버에서 실행한다(~/cl-al-ops/trainer/)
#   공식 설치 문서의 kustomize 경로를 태그로 고정해 쓴다. 처음 설치 때 명령을 파일로 남기지 않아
#   2026-11-27 에 지금 클러스터(kubeflow-system 의 controller-manager·jobset, ClusterTrainingRuntime 8개)에 맞춰 다시 적었다
set -euo pipefail
export KUBECONFIG=~/.kube/cl-al-ops.yaml
V=v2.4.0
kubectl apply --server-side -k "https://github.com/kubeflow/trainer.git/manifests/overlays/manager?ref=$V"
kubectl -n kubeflow-system rollout status deploy/kubeflow-trainer-controller-manager --timeout=300s
kubectl apply --server-side -k "https://github.com/kubeflow/trainer.git/manifests/overlays/runtimes?ref=$V"
kubectl get clustertrainingruntimes
