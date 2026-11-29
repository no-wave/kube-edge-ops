# 매니페스트·이미지 색인과 버전 고정표

책 부록 B 를 옮겼다. 경로는 `lab/` 을 뺀 상대 경로다. 이 공개 저장소에는 4장 행의 `infra/h200/clusterpolicy.backup-20261126.yaml`(서버에 원래 있던 운영 클러스터의 GPU Operator 설정 백업)을 넣지 않았다.

이 책의 실습은 버전과 다이제스트를 고정해야 다시 돌아간다. 엣지는 태그를 상류에 묻지 않도록 다이제스트로 이미지를 받는다(6장). 중앙의 몇몇 도구는 시험 범위가 K3s v1.32 를 벗어나지 않는 마지막 판을 골랐다. 본문 곳곳에 흩어진 경로와 버전을 장마다 다시 찾지 않도록 이 부록에 한데 모았다.

모든 값은 lab/ 아래 매니페스트·Dockerfile·설치 스크립트·결과 JSON 에서 직접 읽었다. 경로는 lab/ 을 뺀 상대 경로로 적는다. 이미지 다이제스트는 앞 12자만 싣는다. 전체 값은 해당 매니페스트에 있다.

> **실습 코드** 색인의 원본은 lab/infra(중앙 h200/·엣지 edge/), lab/apps(이미지 소스), lab/fleet(Argo CD 가 동기화하는 fleet 저장소 사본), lab/code/chNN(장별 실행 코드), lab/results/chNN(결과 JSON)이다. 중앙 쪽 파일은 서버의 ~/cl-al-ops/ 에 사본을 두고 돌린다. 엣지와 출고 스크립트는 Mac 에서 돈다.

## B.1 장별 매니페스트·코드 색인

표 B.1~B.4 는 부별로 나눈 색인이다. 매니페스트·설치 스크립트 열에는 그 장에서 새로 적용한 파일을, 앱 소스 열에는 그 장에서 처음 만든 이미지의 디렉터리를 적었다. 결과 열의 이름은 .json 을 뺀 파일 이름이다. 앞 장의 파일을 고쳐 다시 쓴 경우(예를 들어 10장에서 고친 select)는 처음 나온 장에 둔다.

| 장 | 매니페스트·설치 스크립트 | 앱 소스(lab/apps/) | 코드·결과 |
|---|---|---|---|
| 4장 | infra/h200/install-docker.sh, infra/h200/k3d/(cluster.yaml, Dockerfile.gpu-node, entrypoint-gpu-node.sh, join-gpu-agent.sh, nvidia-device-plugin.yaml, gpu-smoke-test.yaml, gpus.env.example), infra/h200/sync-central.sh, infra/h200/kubeedge/install-cloudcore.sh, infra/h200/up-central.sh, infra/h200/trainer/trainjob-gpu-smoke.yaml, infra/h200/vllm/vllm-judge.yaml, infra/h200/clusterpolicy.backup-20261126.yaml, infra/edge/(tunnel.sh, edge-node.sh, Dockerfile.edgecore, entrypoint-edgecore.sh, patch-edgecore-config.py, edge-smoke-test.yaml) | — | code/ch04/(offline_autonomy.py, trainjob_smoke.py, vllm_smoke.py) → results/ch04/(central-cluster, offline_autonomy, trainjob_smoke, vllm_smoke) |
| 5장 | infra/h200/data/(install-data.sh, kafka.yaml, seaweedfs.yaml, qdrant.yaml, mqtt-central.yaml), infra/edge/edge-bus.sh, infra/edge/k8s/bus/(base/edge-mqtt.yaml, base/nanomq.conf.tmpl, overlays/site-a·site-b) | ingest/(ingest.py, ingest.yaml), sensor-sim/ | code/ch05/(bus_e2e.py, kafka_probe.py, outage_gaps.py, outage_trace.py, store_smoke.py, store_smoke_run.py) → results/ch05/ 8개 |
| 6장 | infra/h200/control/(install-control.sh, gitea.yaml, argocd/kustomization.yaml), infra/h200/registry/(install-registry.sh, zot.yaml, mlflow.yaml, registries.yaml, signing-config.json, cosign.pub), infra/edge/make-cosign-key.sh, infra/edge/k8s/registry/edge-zot.yaml, fleet/apps/edge-model/(base, overlays/site-a·site-b), fleet/argocd/edge-model.yaml | mlflow/, model-agent/, push-image.sh | code/ch06/(publish_model.py, fleet.py, rollout_e2e.py) → results/ch06/(rollout_e2e, offline_restart_only) |
| 7장 | infra/h200/observe/(install-observe.sh, prometheus.yaml, alertmanager.yaml, drift-monitor.yaml), infra/h200/control/(install-trigger.sh, trigger.yaml, argo-workflows/·argo-events/kustomization.yaml), infra/edge/k8s/observe/edge-observe.yaml | drift-monitor/, edge-stats/ | code/ch07/(trigger_e2e.py, smoke_trigger.py, remote_write_e2e.py) → results/ch07/(trigger_e2e, remote_write_e2e, remote_write_e2e_selfmetrics_all) |

*표 B.1 2부(4~7장)*

| 장 | 매니페스트·설치 스크립트 | 앱 소스(lab/apps/) | 코드·결과 |
|---|---|---|---|
| 8장 | infra/edge/k8s/select/edge-select.yaml | select/ | code/ch08/(edge_drift_e2e, edgedrift_rule_check).py → results/ch08/(edge_drift_e2e, edgedrift_rule_fix) |
| 9장 | infra/edge/k8s/labeler/edge-labeler.yaml, infra/h200/data/ingest-labeled.yaml | labeler/ | code/ch09/(late_label_e2e, retention_theory).py → results/ch09/(late_label_e2e, late_label_e2e_retain120, retention_theory) |
| 10장 | infra/edge/k8s/retrain/edge-retrain.yaml | retrain/ | code/ch10/(release.py, canary_e2e.py) → results/ch10/(canary_e2e, canary_e2e_bad, canary_e2e_run1) |

*표 B.2 3부(8~10장)*

| 장 | 매니페스트·설치 스크립트 | 앱 소스(lab/apps/) | 코드·결과 |
|---|---|---|---|
| 11장 | infra/edge/k8s/vision/(kustomization.yaml, edge-vision.yaml, config.pbtxt, quota.json, cosign.pub), infra/h200/data/vision-queue.yaml, code/ch11/k8s/jobs.yaml | triton-cpu/, al-select/, camera-sim/, label-queue/ | code/ch11/(prepare_eurosat.py, corrupt.py, train_student.py, publish_student.py, triton_bench.py, al_select_e2e.py, gain_eval.py, fetch_stream.sh) → results/ch11/ 5개 |
| 12장 | infra/h200/hitl/(install-hitl.sh, teacher.yaml, label-studio.yaml, autolabel.yaml), code/ch12/k8s/teacher-train.yaml | autolabel/(autolabel.py, annotator.py, lsapi.py) | code/ch12/(train_teacher.py, hitl_e2e.py) → results/ch12/(teacher_t1, hitl_e2e) |
| 13장 | infra/h200/train-eval/vision-retrain.yaml, fleet/apps/edge-vision/candidate.json | — | code/ch13/(collect_stages.py, materialize.py, train_cl.py, retrain_flow.py, retrain_e2e.py) → results/ch13/(stages, retrain_e2e) |
| 14장 | fleet/apps/edge-vision/(base, components/shadow, overlays/site-a·site-b), fleet/argocd/edge-vision.yaml | shadow-eval/ | code/ch14/(distill.py, run_distill.py, release_e2e.py) → results/ch14/ 6개 |

*표 B.3 4부(11~14장)*

11장 이후의 서버 매니페스트 가운데 data/ingest-labeled.yaml, data/vision-queue.yaml, hitl/ 아래 파일, judge/ 아래 파일은 서버 사본 디렉터리에서 따로 적용했다. 이 파일들은 뒤에 up-central.sh 의 8단계로 합쳤으므로 클러스터를 처음부터 다시 세울 때는 up-central.sh 한 번이 장 순서대로 적용한다. 7장 trigger.yaml 이 남기는 drift-retrain-request 는 요청 한 줄만 남기고 실제 비전 재학습은 13장 vision-retrain 이 맡는다.

| 장 | 매니페스트·설치 스크립트 | 앱 소스(lab/apps/) | 코드·결과 |
|---|---|---|---|
| 15장 | infra/h200/judge/(sync-judge.sh, install-judge.sh, keda-values.yaml, kafka-topics.yaml, judge-worker.yaml, vllm-scaledobject.yaml), infra/h200/vllm/vllm-judge.yaml | judge/(l0.py, l1.py, worker.py) | code/ch15/(tasks.py, ladder_run.py, run_ladder.py, NOTES.md) → results/ch15/(ladder_perturb, ladder_perturb_ref, ladder_vllm) |
| 16장 | infra/h200/llm/vllm-slm.yaml, infra/edge/k8s/slm/edge-slm.yaml | llama-cpp/, slm-client/ | code/ch16/(memory_eval.py, run_memory.py, sign_slm.py, snapshot.py, edge_slm_e2e.py) → results/ch16/ 6개 |
| 17장 | infra/h200/train-eval/experience-update.yaml(WorkflowTemplate, CronWorkflow), fleet/apps/edge-slm/experience.json | — | code/ch17/(grpo_free.py, experience_step.py, experience_release.py, experience_edge_e2e.py) → results/ch17/ 7개 |
| 18장 | infra/h200/observe/grafana.yaml | — | code/ch18/(dashboard.py, fleet_e2e.py, kpi.py) → results/ch18/(fleet_e2e, fleet_e2e_eth0reset, kpi) |

*표 B.4 5부(15~18장)*

15장은 다른 세션이 세운 실습을 옮겨 온 것이라 기록이 code/ch15/NOTES.md 에 따로 있다. 17장 experience-update.yaml 에는 WorkflowTemplate 과 CronWorkflow(schedules 0 3 * * *)가 함께 들어 있다. 18장 grafana.yaml 은 install-observe.sh 가 7장 구성 요소와 함께 적용한다.

## B.2 이미지 색인

책이 직접 빌드한 이미지는 두 무리다. 엣지에서 도는 이미지는 Mac 에서 arm64 로 빌드하고 apps/push-image.sh 로 중앙 Zot(registry.cl-al-ops.local)에 올린다. 엣지 노드는 노드마다 둔 Zot 미러로 받고 매니페스트는 태그 뒤에 다이제스트를 붙여 고정한다. 중앙에서 도는 이미지는 서버에서 amd64 로 빌드해 k3d image import 로 노드에 바로 넣으므로 레지스트리 다이제스트가 없다. 표 B.5 의 이미지 이름 apps/… 는 registry.cl-al-ops.local/ 을 줄인 것이다.

| 이미지 | 태그 | 다이제스트 앞 12자 | 빌드 위치 | 소스 | 쓰는 장 |
|---|---|---|---|---|---|
| cl-al-ops/edgecore | v1.23.1 | —(Zot 에 올리지 않는다) | Mac arm64 | infra/edge/Dockerfile.edgecore | 4장~ |
| apps/sensor-sim | 0.1.0 | d73ea393d06a | Mac arm64 | apps/sensor-sim/ | 5·6장 |
| apps/sensor-sim | 0.2.0 | 89b3abfb416d | Mac arm64 | apps/sensor-sim/ | 7장 |
| apps/sensor-sim | 0.2.1 | 8964d04f7ea9 | Mac arm64 | apps/sensor-sim/ | 8장 |
| apps/sensor-sim | 0.3.0 | 827da5dd9d12 | Mac arm64 | apps/sensor-sim/ | 9장 |
| apps/sensor-sim | 0.4.0 | d12de959d666 | Mac arm64 | apps/sensor-sim/ | 10·18장 |
| apps/model-agent | 0.2.1 | 17c189b5c915 | Mac arm64 | apps/model-agent/ | 6장(edge-model) |
| apps/model-agent | 0.3.0 | da160b83c9ff | Mac arm64 | apps/model-agent/ | 11·14·16·17장 |
| apps/edge-stats | 0.1.0 | fb31351a1184 | Mac arm64 | apps/edge-stats/ | 7장~ |
| apps/select | 0.2.0 | b0dd44a54717 | Mac arm64 | apps/select/ | 8장(0.1.1)·10장~ |
| apps/labeler | 0.1.0 | 23855889a291 | Mac arm64 | apps/labeler/ | 9장 |
| apps/edge-retrain | 0.1.1 | f1a3f3e4191d | Mac arm64 | apps/retrain/ | 10장 |
| apps/triton-cpu | 26.10 | fa0a3ea180a3 | arm64 | apps/triton-cpu/ | 11·14장 |
| apps/al-select | 0.1.1 | 072d2c00c716 | Mac arm64 | apps/al-select/ | 11·14장 |
| apps/camera-sim | 0.1.0 | a771cffc60f2 | Mac arm64 | apps/camera-sim/ | 11·12·14·18장 |
| apps/camera-sim | 0.2.0 | c21061c047b0 | Mac arm64 | apps/camera-sim/ | 13장 |
| apps/shadow-eval | 0.1.1 | 7abedb037cd4 | Mac arm64 | apps/shadow-eval/ | 14장 |
| apps/llama-cpp | b12329 | 42ba86d4d82b | Mac arm64 | apps/llama-cpp/ | 16~18장 |
| apps/slm-client | 0.1.0 | 실행 인자로 받는다 | Mac arm64 | apps/slm-client/ | 16장 |
| apps/slm-client | 0.2.0 | 실행 인자로 받는다 | Mac arm64 | apps/slm-client/ | 17·18장 |

*표 B.5 엣지 이미지(Mac 빌드, Zot 경유)*

select 는 8장에서 0.1.1 로 시작했고 10장에서 오경보율 지표를 더한 0.2.0 으로 바꿨다. lab 의 매니페스트에는 0.2.0 만 남아 있다. triton-cpu 의 Dockerfile 에는 빌드 위치가 적혀 있지 않아 아키텍처만 적었다. slm-client 는 다이제스트를 매니페스트에 고정하지 않고 실행 코드(code/ch16/edge_slm_e2e.py, code/ch17/experience_edge_e2e.py, code/ch18/fleet_e2e.py)가 인자로 받아 끼운다.

| 이미지 | 태그 | 다이제스트 앞 12자 | 빌드 위치 | 소스 | 쓰는 장 |
|---|---|---|---|---|---|
| cl-al-ops/k3s-gpu | v1.32.13-k3s1 | — | 서버 amd64 | infra/h200/k3d/Dockerfile.gpu-node | 4장~ |
| cl-al-ops/ingest | 0.1.0 | — | 서버 amd64 | apps/ingest/ | 5·9·11장 |
| cl-al-ops/mlflow | 3.18.0 | — | 서버 amd64 | apps/mlflow/ | 6장~ |
| cl-al-ops/drift-monitor | 0.1.0 | — | 서버 amd64 | apps/drift-monitor/ | 7장 |
| cl-al-ops/label-queue | 0.1.0 | — | 서버 amd64 | apps/label-queue/ | 11장 |
| cl-al-ops/autolabel | 0.1.0 | — | 서버 amd64 | apps/autolabel/ | 12장 |
| cl-al-ops/judge | 0.1.0 | — | 서버 amd64 | apps/judge/ | 15~17장 |

*표 B.6 중앙 이미지(서버 빌드, k3d image import)*

판정 이미지 cl-al-ops/judge:0.1.0 은 15장 L0·L1 코드에 더해 16·17장 Job 과 experience-update 워크플로 단계에서도 쓴다. 표 B.7 은 책이 빌드하지 않고 받아 쓰는 외부 이미지다. 이 이미지들은 태그로만 고정했다.

| 이미지 | 태그 | 쓰는 곳 |
|---|---|---|
| rancher/k3s | v1.32.13-k3s1 | infra/h200/k3d/cluster.yaml, Dockerfile.gpu-node 의 바탕 |
| nvcr.io/nvidia/k8s-device-plugin | v0.20.2 | infra/h200/k3d/nvidia-device-plugin.yaml |
| nvcr.io/nvidia/cuda | 12.9.1-base-ubuntu24.04 | infra/h200/k3d/gpu-smoke-test.yaml |
| pytorch/pytorch | 2.15.0-cuda13.4-cudnn9-runtime | TrainJob·GPU Job(4·11~14장) |
| vllm/vllm-openai | v0.32.0 | vllm-judge.yaml, vllm-slm.yaml |
| nvcr.io/nvidia/tritonserver | 26.10-py3 | hitl/teacher.yaml, triton-cpu 빌드 단계 |
| heartexlabs/label-studio | 1.23.2 | hitl/label-studio.yaml |
| emqx/nanomq | 0.25.7-full / 0.25.7-slim | 엣지 edge-mqtt.yaml / 중앙 mqtt-central.yaml |
| chrislusf/seaweedfs | 4.55 | data/seaweedfs.yaml |
| qdrant/qdrant | v1.20.2 | data/qdrant.yaml |
| ghcr.io/project-zot/zot | v2.1.23 | registry/zot.yaml, edge/k8s/registry/edge-zot.yaml |
| gitea/gitea | 28.4.0-rootless | control/gitea.yaml |
| quay.io/prometheus/prometheus | v3.16.0 | observe/prometheus.yaml, 엣지 Agent(edge-observe.yaml) |
| quay.io/prometheus/alertmanager | v0.35.0 | observe/alertmanager.yaml |
| grafana/grafana | 13.3.1 | observe/grafana.yaml |
| python | 3.13-slim | 앱 이미지 바탕, 워크플로 단계(trigger.yaml, vision-retrain.yaml) |
| ubuntu / debian | 24.04 / 13-slim | edgecore·k3s-gpu·triton-cpu 바탕 / llama-cpp 바탕 |
| busybox | 1.37 | edge/edge-smoke-test.yaml |

*표 B.7 외부 이미지*

## B.3 모델·메모리 아티팩트 색인

모델과 메모리는 이미지와 따로 OCI 아티팩트로 Zot 에 올리고 Mac 의 cosign 키로 서명한다(6장). 표 B.8 은 fleet 저장소가 가리키거나 결과 JSON 에 기록된 아티팩트다. 이름이 같아도 버전이 다르면 다른 아티팩트이므로 fleet 은 늘 다이제스트까지 적는다. 앞선 시험 버전(sensor-ae v1~v3·v10~v13·v20·v21, 서명 없는 v23 등)은 Zot·MLflow 에 남아 있지만 표에는 넣지 않았다.

| 아티팩트(Zot) | 다이제스트 앞 12자 | artifactType | 출처 |
|---|---|---|---|
| models/sensor-ae:22 | 5c1aa4188697 | application/vnd.cl-al-ops.model.v1 | fleet/apps/edge-model/overlays, results/ch06/rollout_e2e.json |
| models/eurosat-student:v0 | b0df586e1a1c | application/vnd.cl-al-ops.model.v1 | results/ch11/publish_student_v0.json |
| models/eurosat-student:d1 | 0d3eebefda51 | application/vnd.cl-al-ops.model.v1 | fleet/apps/edge-vision/overlays, results/ch14/publish_d1.json |
| models/eurosat-student:teacher | b77f8619ce89 | application/vnd.cl-al-ops.model.v1 | results/ch14/publish_teacher.json(섀도 대조용) |
| models/qwen3.5-4b:q4_k_m | 78745ab65ab3 | —(GGUF) | results/ch16/sign_slm.json |
| memory/fewshot:m16-s0 | fa420a9bc3f3 | application/vnd.cl-al-ops.memory.v1 | results/ch16/snapshot_m16-s0.json |
| memory/experience:e1 | 15a51e30140e | application/vnd.cl-al-ops.experience.v1 | results/ch17/release_e1.json |
| memory/experience:e1-bad | f3b0662af118 | application/vnd.cl-al-ops.experience.v1 | results/ch17/release_e1-bad.json(되돌림 시험용) |

*표 B.8 OCI 아티팩트*

서명은 투명성 로그 없이 만든다. 서명 설정은 infra/h200/registry/signing-config.json 이고 검증은 공개 키(cosign.pub)와 tlog 검증 끔 옵션으로 망 밖 접속 없이 한다. 실습 환경에 한정한 설정이다.

## B.4 구성 요소 버전 고정표

표 B.9 는 플랫폼과 중앙·엣지 구성 요소의 버전이다. 버전마다 그 값을 읽은 lab 파일을 함께 적었다. Kubeflow Trainer 는 설치 스크립트가 lab 에 없어 4장 확인 결과 JSON 의 기록을 따른다. KEDA 2.19.0 은 K3s v1.32 를 시험 범위에 넣은 마지막 판이라 골랐고(keda-values.yaml 주석), river 0.26.1 은 0.27.0 이 배포된 지 2주가 지나지 않아 골랐다(select Dockerfile 주석).

| 구분 | 구성 요소 | 고정 버전 | 확인한 lab 파일 |
|---|---|---|---|
| 플랫폼 | K3s(중앙) | v1.32.13+k3s1 | infra/h200/k3d/cluster.yaml, results/ch04/central-cluster.json |
| 플랫폼 | k3d | v5.9.0 | results/ch04/central-cluster.json |
| 플랫폼 | KubeEdge(CloudCore·EdgeCore) | v1.23.1 | infra/h200/kubeedge/install-cloudcore.sh, infra/edge/Dockerfile.edgecore |
| 플랫폼 | Docker(서버 / Mac) | 29.10.1 / 29.8.2 | infra/h200/install-docker.sh, results/ch04/central-cluster.json |
| 플랫폼 | NVIDIA device plugin | v0.20.2 | infra/h200/k3d/nvidia-device-plugin.yaml |
| 플랫폼 | NVIDIA 드라이버 / Container Toolkit | 620.70.06 / 1.20.2 | results/ch04/central-cluster.json |
| GitOps·작업 | Argo CD | v3.6.3 | infra/h200/control/argocd/kustomization.yaml |
| GitOps·작업 | Argo Workflows | v4.1.6 | infra/h200/control/argo-workflows/kustomization.yaml |
| GitOps·작업 | Argo Events(EventBus JetStream) | v1.9.11(2.10.29) | infra/h200/control/argo-events/kustomization.yaml, trigger.yaml |
| GitOps·작업 | Kubeflow Trainer | v2.4.0 | results/ch04/trainjob_smoke.json(설치 스크립트는 lab 에 없다) |
| GitOps·작업 | KEDA | 2.19.0 | infra/h200/judge/install-judge.sh, keda-values.yaml |
| GitOps·작업 | Gitea | 28.4.0(rootless) | infra/h200/control/gitea.yaml |
| 데이터 | Strimzi / Kafka | 1.3.1 / 4.3.2 | infra/h200/data/install-data.sh, kafka.yaml |
| 데이터 | NanoMQ | 0.25.7 | infra/edge/k8s/bus/base/edge-mqtt.yaml, infra/h200/data/mqtt-central.yaml |
| 데이터 | SeaweedFS | 4.55 | infra/h200/data/seaweedfs.yaml |
| 데이터 | Qdrant(서버 / 클라이언트) | v1.20.2 / 1.20.0 | infra/h200/data/qdrant.yaml, apps/ingest/Dockerfile |
| 레지스트리 | Zot | v2.1.23 | infra/h200/registry/zot.yaml, infra/edge/k8s/registry/edge-zot.yaml |
| 레지스트리 | MLflow | 3.18.0 | apps/mlflow/Dockerfile, lab/requirements-mac.txt(mlflow-skinny) |
| 레지스트리 | ORAS | 1.4.0 | apps/model-agent/Dockerfile |
| 레지스트리 | cosign | 3.1.6 | apps/model-agent/Dockerfile, results/ch06/rollout_e2e.json |
| 관측 | Prometheus(중앙·엣지 Agent) | v3.16.0 | infra/h200/observe/prometheus.yaml, infra/edge/k8s/observe/edge-observe.yaml |
| 관측 | Alertmanager | v0.35.0 | infra/h200/observe/alertmanager.yaml |
| 관측 | Grafana | 13.3.1 | infra/h200/observe/grafana.yaml |
| 관측 | Evidently / pandas | 0.7.23 / 2.3.3 | apps/drift-monitor/Dockerfile |
| 관측 | river | 0.26.1 | apps/select/Dockerfile |
| 서빙 | Triton Inference Server | 26.10 | infra/h200/hitl/teacher.yaml, apps/triton-cpu/Dockerfile |
| 서빙 | vLLM | v0.32.0 | infra/h200/vllm/vllm-judge.yaml, infra/h200/llm/vllm-slm.yaml |
| 서빙 | llama.cpp | b12329 | apps/llama-cpp/Dockerfile |
| 사람 검수 | Label Studio | 1.23.2(API 는 1.23.0 으로 응답) | infra/h200/hitl/label-studio.yaml |

*표 B.9 구성 요소*

엣지 노드 안의 kubelet 은 v1.32.10-kubeedge-v1.23.1, containerd 는 2.2.1 이고 중앙 K3s 의 containerd 는 2.1.5-k3s1.32 다(results/ch04/central-cluster.json). 서버의 기존 kubeadm 클러스터(v1.36.6, Cilium)는 책에서 쓰지 않는다. GPU 는 번호가 바뀔 수 있어 UUID 로 고정했다. 책용 4장은 GPU-2960b8f4, GPU-14b8df89, GPU-1f96f696, GPU-dd7e01ed 로 시작한다.

## B.5 Python 패키지와 모델·데이터셋 고정

앱 이미지는 모두 python:3.13-slim 위에 pip 로 버전을 고정해 설치한다. 표 B.10 은 Dockerfile·requirements-mac.txt·Job 명령에서 읽은 버전이다. boto3 는 두 버전이 섞여 있다. 앱 이미지와 Mac 출고 환경은 1.44.12 이고 pytorch 이미지 위에서 도는 GPU 학습 Job 과 vision-retrain 워크플로 단계는 실행 때 1.44.2 를 받는다. 결과에는 영향이 없었으나 하나로 맞출 대상이다.

| 패키지 | 버전 | 쓰는 이미지·작업 |
|---|---|---|
| numpy | 2.5.5 | model-agent, select, al-select, autolabel, camera-sim, shadow-eval, edge-retrain, Mac 출고 |
| onnxruntime | 1.32.0 | model-agent, select, Mac 출고 |
| onnx | 1.23.2 | edge-retrain, GPU 학습 Job, Mac 출고 |
| scipy | 1.18.1 | select |
| river | 0.26.1 | select |
| paho-mqtt | 2.2.0 | ingest, sensor-sim, labeler, select, al-select, camera-sim, shadow-eval, edge-stats, edge-retrain, label-queue |
| prometheus-client | 0.26.0 | edge-stats, select, labeler, edge-retrain, al-select, shadow-eval, drift-monitor |
| confluent-kafka | 2.16.2 | ingest, label-queue, autolabel, drift-monitor, judge |
| tritonclient[http] | 2.74.0 | al-select, autolabel |
| boto3 | 1.44.12 / 1.44.2 | ingest·mlflow·Mac 출고 / GPU 학습 Job·vision-retrain 단계 |
| qdrant-client | 1.20.0 | ingest |
| evidently / pandas | 0.7.23 / 2.3.3 | drift-monitor |
| pillow | 13.0.0 | autolabel, eurosat-prepare Job |
| mlflow / mlflow-skinny | 3.18.0 | 중앙 MLflow / Mac 출고 |
| torch(이미지 안) | 2.15.0+cu134 | pytorch/pytorch 이미지(results/ch04/trainjob_smoke.json) |

*표 B.10 Python 패키지*

표 B.11 은 모델과 데이터셋이다. 라이선스 칸에는 lab 파일에 적힌 것만 옮겼다. Qwen3-8B 는 lab 에 기록이 없어 vllm-judge 파드의 모델 카드(README.md 머리말 license: apache-2.0)에서 읽었다. EuroSAT 의 MIT 는 Zenodo 레코드 원문에서도 확인했다(2026-11-27). EuroSAT 은 원본 압축 파일을 S3 datasets/eurosat/ 에 두고 prepare_eurosat.py 가 시드 0 으로 test·seed·stream-site-a·stream-site-b 로 나눠 datasets/eurosat/v1/ 에 쓴다.

| 대상 | 고정 값 | 라이선스(lab 기록) | 확인한 lab 파일 |
|---|---|---|---|
| 판정 모델 | Qwen/Qwen3-8B(served-model-name judge) | Apache-2.0(모델 카드) | infra/h200/vllm/vllm-judge.yaml |
| 엣지·중앙 SLM | Qwen3.5-4B, 엣지는 GGUF Q4_K_M | Apache-2.0 | infra/h200/llm/vllm-slm.yaml, infra/edge/k8s/slm/edge-slm.yaml |
| 비전 데이터셋 | EuroSAT RGB(64×64, 10클래스), Zenodo 7711810 의 EuroSAT_RGB.zip, 시드 0 분할 v1 | MIT | code/ch11/prepare_eurosat.py(manifest source 필드) |

*표 B.11 모델·데이터셋*

## 정리

이 부록의 색인은 lab/ 의 파일을 그대로 옮긴 것이라 파일이 바뀌면 같이 바뀐다. 엣지 이미지와 모델은 다이제스트로, 중앙 이미지와 외부 이미지는 태그로 고정했다. 버전은 대부분 2026년 11월 말 기준이고 K3s v1.32·KubeEdge 1.23 호환 범위가 여러 도구의 상한을 정했다.

## 더 읽을거리

- KubeEdge 문서: https://kubeedge.io/docs
- K3s 문서: https://docs.k3s.io
- Kubeflow Trainer 문서: https://www.kubeflow.org/docs/components/trainer/
- KEDA 문서, Kafka 스케일러: https://keda.sh/docs/latest/scalers/apache-kafka/
- Zot 문서: https://zotregistry.dev
- ORAS 문서: https://oras.land/docs
- Sigstore cosign 문서: https://docs.sigstore.dev/cosign/
- EuroSAT 데이터셋(Zenodo 7711810): https://zenodo.org/records/7711810
