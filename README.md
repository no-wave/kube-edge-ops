# 연속·능동 학습 운영을 위한 MLOps with Python


<img src="https://github.com/no-wave/kube-edge-ops/blob/main/Kube-Edge-MLOps.png" width="500" height="707"/>

「연속·능동 학습 운영을 위한 MLOps with Python」의 실습 코드다. 중앙 GPU 서버의 쿠버네티스와 Mac 위 엣지 노드 두 대를 KubeEdge 로 묶고, 그 위에서 연속 학습(continual learning)·능동 학습(active learning) 루프를 세 번 돌린다. IoT 센서, 위성 영상 분류(Triton), 가중치를 고정한 LLM 이 그 세 루프다.

이책의 논지는 한 줄이다. **루프는 하나, 정책은 셋이다. 엣지는 고르고 중앙은 가르친다.** 감지 → 선별 → 라벨링 → 학습(또는 메모리 갱신) → 평가 → 출고 → 모니터링의 7단계를 세 데이터 유형이 함께 쓰고, 단계를 어디서 돌리고 무엇을 업링크로 올리는지만 다르다.

이 저장소의 `lab/results/` 에는 책의 모든 수치가 나온 실측 JSON 이 그대로 들어 있다. 원고의 숫자는 이 파일에서만 가져왔다.

## 구성

```
lab/
  infra/h200/     중앙 클러스터(GPU 서버): k3d·K3s v1.32, CloudCore, 데이터 버스, GitOps, 관측, HITL, judge
  infra/edge/     엣지(Mac): SSH 터널, EdgeCore 컨테이너, 엣지 매니페스트(kustomize)
  apps/           직접 빌드하는 이미지의 소스(엣지 arm64, 중앙 amd64)
  fleet/          Argo CD 가 동기화하는 fleet 저장소 사본(클러스터 안 Gitea 에 push 한다)
  code/chNN/      장별 실행 코드(종단 실측, 학습·평가 Job, 출고 스크립트)
  results/chNN/   책에 실린 실측 결과 JSON
jupyter/          장별 노트북 18개(실행 결과까지 저장)
LICENSE           Apache License 2.0
docs/
  SETUP.md        환경을 처음부터 세우는 순서
  INDEX.md        장별 매니페스트·코드 색인, 이미지·아티팩트 색인, 버전 고정표(책 부록 B)
  NOTES.md        설치하며 걸린 것과 실습 환경 한정 설정
```

## 실습 환경

| 구분 | 책에서 쓴 구성 | 최소 조건 |
|---|---|---|
| 중앙 | Ubuntu 24.04 GPU 서버(H200 NVL), Docker 29.10.1 위 k3d v5.9.0 · K3s v1.32.13. GPU 4장을 이 클러스터에만 준다 | NVIDIA GPU 1장 이상(실습 크기는 1장으로도 돈다), Docker, NVIDIA Container Toolkit(CDI) |
| 엣지 | Apple Silicon Mac, Docker Desktop(VM CPU 10·메모리 약 8GB) 위 KubeEdge v1.23.1 EdgeCore 컨테이너 2개(site-a, site-b) | arm64 Docker 환경. 16장 엣지 LLM 은 엣지 VM 메모리 8GB 근처가 필요하다 |
| 망 | Mac → 서버 SSH 터널. 서버는 모든 포트를 127.0.0.1 에만 연다 | `ssh <서버>` 가 비밀번호 없이 되는 것 |

KubeEdge 1.23 의 호환 범위가 K8s 1.30~1.32 라서 중앙은 K3s v1.32 로 따로 띄운다. 서버에 이미 다른 쿠버네티스가 있어도 건드리지 않는다.

## 빠른 시작

자세한 순서와 확인 방법은 [docs/SETUP.md](docs/SETUP.md) 에 있다. 큰 흐름은 아래와 같다.

1. Mac 의 `~/.ssh/config` 에 서버를 `Host h200` 으로 등록한다. 스크립트가 이 이름으로 서버에 붙는다.
2. 서버에 Docker·NVIDIA Container Toolkit 을 준비하고 CDI 명세(`/etc/cdi/nvidia.yaml`)를 만든다.
3. `lab/infra/h200/k3d/gpus.env.example` 을 `gpus.env` 로 복사해 클러스터에 줄 GPU UUID 를 적는다.
4. Mac 에서 서버로 사본을 보내고 중앙 클러스터를 세운다.
   ```bash
   lab/infra/h200/sync-central.sh
   ssh h200 '~/cl-al-ops/up-central.sh'
   scp h200:.kube/cl-al-ops.yaml ~/.kube/cl-al-ops.yaml
   ```
5. Mac 에서 터널을 열고 엣지 노드를 붙인다.
   ```bash
   lab/infra/edge/tunnel.sh up
   lab/infra/edge/edge-node.sh up site-a
   lab/infra/edge/edge-node.sh up site-b
   ```
6. 서명 키를 만들고(공개 키가 저장소의 네 곳에 들어간다) 장 순서대로 엣지 구성 요소를 올린다.
   ```bash
   lab/infra/edge/make-cosign-key.sh
   ```

Python 환경은 둘이다. 실행 스크립트용 `lab/.venv` 와 노트북용 `jupyter/.venv` 다.

```bash
uv venv lab/.venv && uv pip install -p lab/.venv -r lab/requirements-mac.txt
uv venv jupyter/.venv && uv pip install -p jupyter/.venv --exclude-newer 2026-11-13 -r jupyter/requirements.txt
jupyter/.venv/bin/python -m ipykernel install --user --name cl-al-ops
```

oras 1.4.0, cosign 3.1.6, keadm 1.23.1 은 Mac 의 `~/.local/bin` 에 둔다. 출고 스크립트가 이 경로를 바로 부른다.

## 장별 안내

노트북은 클러스터를 읽기만 한다. 몇 분에서 몇 시간 걸리는 종단 실측은 노트북에서 다시 돌리지 않고(`RUN_E2E = False`) 아래 스크립트로 돌린다. 스크립트는 결과를 `lab/results/chNN/` 에 덮어쓰니 책의 값과 비교하려면 `git diff` 로 본다.

| 장 | 주제 | 노트북 | 핵심 실행 |
|---|---|---|---|
| 1 | 신호 기반 운영 루프 | `01_Signal_Driven_Loop` | 노트북만(결과 JSON 을 모아 읽는다) |
| 2 | 연속 학습·능동 학습 최소 이론 | `02_CL_AL_Minimal_Theory` | 노트북만 |
| 3 | 엣지 선별과 중앙 학습의 역할 분담 | `03_Edge_Central_Roles` | 노트북만 |
| 4 | GPU 서버 중앙 클러스터와 Mac 엣지 | `04_Central_Cluster_Edge_Nodes` | `up-central.sh`, `edge-node.sh`, `code/ch04/offline_autonomy.py` |
| 5 | 데이터 버스와 저장소 | `05_Data_Bus_Storage` | `edge-bus.sh up site-a`, `code/ch05/bus_e2e.py`, `outage_trace.py` |
| 6 | GitOps 출고와 OCI 레지스트리 | `06_GitOps_OCI_Registry` | `code/ch06/fleet.py bootstrap`, `publish_model.py`, `rollout_e2e.py` |
| 7 | 관측 지표와 재학습 트리거 | `07_Observability_Triggers` | `kubectl apply -f infra/edge/k8s/observe/edge-observe.yaml`, `code/ch07/trigger_e2e.py` |
| 8 | 엣지 드리프트 감지 | `08_Edge_Drift_Detection` | `infra/edge/k8s/select/`, `code/ch08/edge_drift_e2e.py` |
| 9 | 지연 라벨의 수집과 조인 | `09_Late_Labels` | `infra/edge/k8s/labeler/`, `code/ch09/late_label_e2e.py` |
| 10 | 엣지 경량 재학습과 카나리 출고 | `10_Edge_Retrain_Canary` | `infra/edge/k8s/retrain/`, `code/ch10/canary_e2e.py`(출고 컨트롤러는 Mac 에서 돈다) |
| 11 | 엣지 능동 학습 선별기 | `11_Edge_AL_Selector` | `code/ch11/k8s/jobs.yaml`, `fetch_stream.sh`, `al_select_e2e.py`, `gain_eval.py` |
| 12 | Teacher 자동 라벨과 사람 검수 | `12_Teacher_Human_Review` | `infra/h200/hitl/install-hitl.sh`, `code/ch12/hitl_e2e.py` |
| 13 | 리플레이 재학습과 망각 게이트 | `13_Replay_Forgetting_Gate` | `code/ch13/collect_stages.py`, `retrain_e2e.py` |
| 14 | 지식 증류와 엣지 출고 | `14_Distillation_Edge_Release` | `code/ch14/run_distill.py`, `release_e2e.py` |
| 15 | L0·L1·L2 검증 계단 | `15_Verification_Ladder` | `infra/h200/judge/sync-judge.sh install`, `code/ch15/run_ladder.py --measure` |
| 16 | 동적 few-shot 메모리 | `16_Dynamic_Fewshot_Memory` | `code/ch16/run_memory.py`, `snapshot.py`, `edge_slm_e2e.py` |
| 17 | 학습 없는 강화 학습과 경험 규칙집 | `17_Training_Free_RL` | `infra/h200/train-eval/experience-update.yaml`, `code/ch17/experience_release.py`, `experience_edge_e2e.py` |
| 18 | 플릿 운영과 통합 지표 | `18_Fleet_Operations` | `code/ch18/fleet_e2e.py`, `kpi.py` |

경로는 `lab/` 을 뺀 상대 경로다. 장마다 새로 적용한 파일과 그 장의 결과 파일 전체는 [docs/INDEX.md](docs/INDEX.md) 에 있다. 실행 코드의 첫 줄 docstring 에 사용법과 전제(터널, 앞 장 구성)가 적혀 있다.

## 데이터와 모델

- IoT 루프는 합성 센서 스트림(`apps/sensor-sim`)을 쓴다. 드리프트 시점을 정답으로 알 수 있다.
- 비전 루프는 EuroSAT RGB(64×64, 10클래스)를 쓴다. 저장소에는 데이터를 넣지 않는다. 11장 `code/ch11/k8s/jobs.yaml` 의 준비 Job 이 S3(SeaweedFS)에 분할을 만들고, `fetch_stream.sh` 가 카메라 sim 용 스트림을 `apps/camera-sim/data/` 로 받는다. 데이터셋의 라이선스는 원 배포처에서 확인한다.
- LLM 루프는 정답 검증이 가능한 합성 과제(`code/ch15/tasks.py`)를 쓴다. 중앙 judge 는 Qwen3-8B(vLLM), 풀이 SLM 은 Qwen3.5-4B(중앙 vLLM, 엣지 llama.cpp GGUF q4_k_m)다. 가중치는 각자 Hugging Face 에서 받는다.

## 실습 환경 한정 설정

이 저장소의 설정은 단일 서버·터널 안 실습을 위해 몇 가지 보안 장치를 일부러 껐다. 운영 환경에 그대로 쓰지 않는다. kubelet 인증서 검증 끔(K3s `kubelet-certificate-authority=`), Prometheus remote write 무인증, cosign 투명성 로그 끔(`--insecure-ignore-tlog`, 공개 Rekor 에 아무것도 보내지 않는다), 평문 HTTP 레지스트리가 그것이다. 자세한 것은 [docs/NOTES.md](docs/NOTES.md) 에 있다.

비밀값은 저장소에 없다. S3 키, Gitea·Zot·Label Studio·Grafana 계정은 설치 스크립트가 처음 한 번 만들어 쿠버네티스 Secret 에만 넣는다. cosign 개인 키와 암호는 Mac 의 `~/.config/cl-al-ops/` 에만 둔다. 저장소의 `cosign.pub` 네 개는 책 실측 때 쓴 공개 키이고 `make-cosign-key.sh` 가 각자의 키로 바꾼다.

## 라이선스

이 저장소의 코드·매니페스트·노트북·문서는 [Apache License 2.0](LICENSE) 을 따른다. 책 원고는 이 저장소에 없다. 실습이 받아 쓰는 데이터셋(EuroSAT), 모델 가중치(Qwen3-8B, Qwen3.5-4B), 컨테이너 이미지(Triton, vLLM, llama.cpp 등)는 각 배포처의 라이선스를 따른다.
