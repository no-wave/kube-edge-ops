# 환경 구성 순서

책 4~7장에서 세운 뼈대를 처음부터 다시 세우는 순서다. 명령은 저장소 루트(Mac)에서 실행한다. 서버 쪽 명령은 `ssh h200 '…'` 으로 적었다.

## 0. 준비물

Mac(엣지)

- Docker Desktop(arm64). 설정은 바꾸지 않는다. 엣지 VM 메모리는 16장 엣지 LLM 을 올릴 때 8GB 근처가 필요하다.
- `kubectl`, `helm`, `uv`, `openssl`, `rsync`
- `~/.local/bin/oras`(1.4.0), `~/.local/bin/cosign`(3.1.6). 출고 스크립트가 이 경로를 그대로 부른다.
- `~/.ssh/config` 의 `Host h200` 항목. 비밀번호 없이 붙어야 한다(스크립트가 `BatchMode=yes` 로 부른다).

서버(중앙)

- Linux x86_64, NVIDIA 드라이버, Docker, NVIDIA Container Toolkit
- `~/.local/bin/k3d`(v5.9.0), `~/.local/bin/keadm`(v1.23.1), `kubectl`, `helm`, `python3`
- 서버 사용자가 docker 그룹에 있어야 한다(스크립트가 sudo 없이 docker 를 부른다)

## 1. 서버의 Docker 와 GPU 명세

서버에 쿠버네티스가 없으면 배포판 기본 방법으로 Docker 와 NVIDIA Container Toolkit 을 설치하면 된다. 책의 서버에는 kubeadm 클러스터가 이미 돌고 있어서 그 containerd 와 겹치지 않게 `lab/infra/h200/install-docker.sh` 로 따로 설치했다(Docker 정적 바이너리, 별도 containerd 인스턴스, FORWARD 정책 유지). 이 스크립트는 sudo 가 필요하고 서버 관리자와 맞춘 뒤 돌린다.

GPU 는 Docker 내장 CDI 로 UUID 를 지정해 넘긴다. 명세를 한 번 만들고, 컨테이너 안에서 GPU 가 보이는지 확인한다.

```bash
ssh h200 'sudo nvidia-ctk cdi generate --device-name-strategy=uuid --output=/etc/cdi/nvidia.yaml'
ssh h200 'nvidia-smi -L'
ssh h200 'docker run --rm --device nvidia.com/gpu=<GPU UUID> ubuntu:24.04 nvidia-smi -L'
```

드라이버를 올리거나 GPU 구성이 바뀌면 명세를 다시 만든다. Docker 29 의 `--gpus` 는 책의 서버에서 실패해서(AMD CDI 명세를 찾는다) k3d `--gpus` 대신 GPU 노드를 `docker run --device` 로 따로 붙인다.

## 2. GPU 지정

클러스터에 줄 GPU 의 UUID 를 적는다. 이 파일은 저장소에 들어가지 않는다.

```bash
cp lab/infra/h200/k3d/gpus.env.example lab/infra/h200/k3d/gpus.env
# GPU_UUIDS=GPU-…,GPU-… 로 고친다(nvidia-smi -L 의 UUID, 쉼표로 구분)
```

책은 4장을 줬다(vLLM judge, Teacher, 재학습·증류, 롤아웃 반복). 실습 크기는 1장으로도 돌지만 judge·Teacher·SLM 을 동시에 띄우는 장(15~18장)은 GPU 가 모자라면 앞 장의 GPU 파드를 내려야 한다.

## 3. 중앙 클러스터

```bash
lab/infra/h200/sync-central.sh                 # lab/infra/h200·lab/apps·lab/code/ch11 → 서버 ~/cl-al-ops/
ssh h200 '~/cl-al-ops/up-central.sh'           # 처음부터 세운다(지우기: up-central.sh delete)
scp h200:.kube/cl-al-ops.yaml ~/.kube/cl-al-ops.yaml
```

`up-central.sh` 는 다음 순서로 돈다. k3d 서버 노드 → GPU agent 노드 → NVIDIA device plugin → KubeEdge CloudCore → data(Kafka·SeaweedFS·Qdrant·중앙 MQTT, 적재 앱) → control·registry(Gitea·Argo CD·Zot·MLflow) → observe(Prometheus·Alertmanager·드리프트 감시·Grafana)와 Argo Workflows·Events 트리거 → Kubeflow Trainer, 9·11장 큐, 12장 hitl, 15장 judge, 13·17장 워크플로, 16장 vllm-slm.

중앙 이미지(ingest·mlflow·drift-monitor·label-queue·autolabel·judge·k3s-gpu)는 서버에서 빌드해 `k3d image import` 로 넣는다. 레지스트리를 거치지 않는다.

16장 SLM 가중치는 GPU 노드 안 hostPath 에 둔다. 서버에 받아 둔 Hugging Face 스냅샷을 노드 컨테이너로 복사한다(`up-central.sh` 끝의 주석). judge 가중치(Qwen3-8B)는 vLLM 이 PVC hf-cache 에 직접 받는다.

확인:

```bash
lab/infra/edge/tunnel.sh up
KUBECONFIG=~/.kube/cl-al-ops.yaml kubectl get nodes
KUBECONFIG=~/.kube/cl-al-ops.yaml kubectl describe node k3d-cl-al-ops-gpu-0 | grep nvidia.com/gpu
```

GPU 노드의 `nvidia.com/gpu` 할당량이 gpus.env 에 적은 수와 같아야 한다.

## 4. SSH 터널과 엣지 노드

서버는 모든 포트를 127.0.0.1 에만 연다. Mac 이 터널로 끌어오고, 엣지 컨테이너는 `host.docker.internal` 로 붙는다.

| 포트 | 용도 | 장 |
|---|---|---|
| 10000·10002·10004 | CloudCore | 4 |
| 6550 | 중앙 쿠버네티스 API | 4 |
| 11883 | 중앙 MQTT 입구 | 5 |
| 15000 | Zot 레지스트리 입구 | 6 |
| 19090 | Prometheus remote write 입구 | 7 |

```bash
docker build --platform linux/arm64 -f lab/infra/edge/Dockerfile.edgecore -t cl-al-ops/edgecore:v1.23.1 lab/infra/edge
lab/infra/edge/tunnel.sh up
lab/infra/edge/edge-node.sh up site-a
lab/infra/edge/edge-node.sh up site-b
```

가입 토큰은 실행할 때마다 서버에서 받아 오고 파일에 남기지 않는다. 망 단절 실습은 `edge-node.sh cut site-a` / `heal site-a` 로 한다. Mac 이 잠들면 터널이 닫히니 긴 실측 중에는 잠자기를 막는다.

## 5. 장별 엣지 구성 요소

Mac 의 kubectl 은 `export KUBECONFIG=~/.kube/cl-al-ops.yaml` 로 중앙 클러스터를 본다(스크립트들은 스스로 이 값을 쓴다).

| 장 | 명령 |
|---|---|
| 5 | `lab/infra/edge/edge-bus.sh up site-a` (site-b 도) |
| 6 | `lab/infra/edge/make-cosign-key.sh`, `kubectl apply -f lab/infra/edge/k8s/registry/edge-zot.yaml`, `lab/.venv/bin/python lab/code/ch06/fleet.py bootstrap` |
| 7 | `kubectl apply -f lab/infra/edge/k8s/observe/edge-observe.yaml` |
| 8 | `kubectl apply -f lab/infra/edge/k8s/select/edge-select.yaml` |
| 9 | `kubectl apply -f lab/infra/edge/k8s/labeler/edge-labeler.yaml` |
| 10 | `kubectl apply -f lab/infra/edge/k8s/retrain/edge-retrain.yaml` |
| 11 | EuroSAT 준비(아래), `kubectl apply -k lab/infra/edge/k8s/vision`. 14장부터는 fleet 의 `apps/edge-vision` 을 Argo CD 가 맡는다 |
| 16 | `kubectl apply -f lab/infra/edge/k8s/slm/edge-slm.yaml` (site-a) |

엣지 이미지는 Mac 에서 arm64 로 빌드해 `lab/apps/push-image.sh <로컬 이미지> <Zot 레포:태그>` 로 중앙 Zot 에 올린다. 매니페스트는 다이제스트로 고정돼 있으므로 다시 빌드하면 새 다이제스트로 바꿔 적는다. 이미지 목록과 책에서 쓴 다이제스트는 [INDEX.md](INDEX.md) 의 B.2 에 있다.

## 6. EuroSAT 준비(11장)

Zenodo 레코드 7711810 의 `EuroSAT_RGB.zip` 을 받아 SeaweedFS 의 `datasets` 버킷 `eurosat/EuroSAT_RGB.zip` 에 올린다. 책에서 쓴 파일의 sha256 은 `b4f5b234ecb7d7ff9c6cddb046543b4717c53fd6e9815be6c0e80cc614f51b90` 이다. S3 키는 Secret `data/s3-credentials` 에 있고 엔드포인트는 클러스터 안 `http://s3.data.svc:8333` 이다(Mac 에서는 `kubectl -n data port-forward svc/s3 18333:8333` 을 띄우고 `http://127.0.0.1:18333` 으로 붙는다. `fetch_stream.sh` 도 이 포워드를 전제로 한다).

```bash
kubectl -n train-eval create configmap ch11-code --from-file=lab/code/ch11/corrupt.py \
  --from-file=lab/code/ch11/prepare_eurosat.py --from-file=lab/code/ch11/train_student.py
kubectl apply -f lab/code/ch11/k8s/jobs.yaml     # eurosat-prepare → student-v0
lab/code/ch11/fetch_stream.sh                    # 카메라 sim 용 스트림 npz 를 apps/camera-sim/data/ 로 받는다
```

## 7. 지우기

```bash
lab/infra/edge/edge-node.sh down site-a
lab/infra/edge/edge-node.sh down site-b
lab/infra/edge/tunnel.sh down
ssh h200 '~/cl-al-ops/up-central.sh delete'
```

GPU 노드를 다시 만들면 노드 안 이미지와 local-path PVC 가 사라진다. 상태 있는 서비스는 server-0 에 두고, 큰 이미지는 `docker save <이미지> | docker exec -i k3d-cl-al-ops-gpu-0 ctr -n k8s.io images import -` 로 다시 넣는다.
