# 운영 메모

책을 쓰며 실습 환경을 세울 때 걸린 것과 고친 방법이다. 책 본문의 「운영 메모」 콜아웃과 같은 내용을 장 순서로 모았다.

## 실습 환경 한정 설정

운영 환경에 그대로 옮기지 않는다.

| 설정 | 어디 | 이유 |
|---|---|---|
| K3s `--kube-apiserver-arg=kubelet-certificate-authority=` | `infra/h200/k3d/cluster.yaml` | 엣지 kubelet 인증서에 엣지 IP SAN 이 없어 `kubectl logs·exec` 가 x509 로 실패한다. kubelet 인증서 검증을 끈다 |
| K3s `--egress-selector-mode=disabled` | 같은 파일 | 없으면 엣지 파드의 `kubectl logs·exec` 가 502 로 실패한다 |
| Prometheus remote write 무인증 | `infra/h200/observe/prometheus.yaml` | 입구가 SSH 터널 안에만 있다 |
| cosign 투명성 로그·타임스탬프 끔 | `infra/h200/registry/signing-config.json`, 검증 `--insecure-ignore-tlog=true` | 공개 Sigstore Rekor 에 아무것도 보내지 않고 망 밖 접속 없이 검증한다 |
| 평문 HTTP 레지스트리 | Zot, 엣지 미러 | 단일 서버 실습. 검증 `--allow-http-registry` |
| Label Studio 레거시 토큰 | `infra/h200/hitl/label-studio.yaml` | 1.23 은 조직을 처음 만들 때만 `LABEL_STUDIO_ENABLE_LEGACY_API_TOKEN` 을 본다. 401 이 나면 PVC 를 지우고 다시 띄운다 |

## 4장 중앙과 엣지

- 노드를 지워도 그 노드에 묶인 파드 객체는 남는다. 같은 이름으로 다시 가입하면 CloudCore 가 그 파드를 새 엣지에 내려보내지 않는다. `edge-node.sh down` 이 노드의 파드를 함께 지운다.
- GPU 노드의 기본 런타임은 nvidia 다. Kubeflow Trainer `runtimePatches` 로는 `runtimeClassName` 을 줄 수 없어서다. GPU 를 요청하지 않은 컨테이너에는 runc 처럼 동작한다.
- GPU 는 번호가 아니라 UUID 로 고정한다. GPU 를 늘리면 번호와 UUID 대응이 바뀐다.

## 5장 데이터 버스

엣지 NanoMQ 브리지 설정 세 개가 유실을 가른다(`infra/edge/k8s/bus/base/nanomq.conf.tmpl`).

- `resend_interval`: 캐시는 이 주기마다 한 건씩 보낸다. 기본 5000ms 로는 60초 단절분을 못 따라잡는다. 20ms 로 둔다.
- `keepalive`·`cancel_timeout`: 망이 끊겨도 TCP 는 바로 모른다. 브리지는 PINGREQ 에 응답이 없어야 단절을 안다. 그 전에 `cancel_timeout` 으로 취소된 in-flight QoS 1 메시지는 캐시에 남지 않고 사라진다. 조건은 「단절 감지 시간 < cancel_timeout」이다. 최종값은 keepalive 5s, cancel_timeout 30000ms 다.
- 밀린 분량과 새 분량이 섞여 도착 순서가 어긋난다. 하류는 seq 로 정렬·중복 제거한다(최소 한 번 전달).
- 서비스 이름 `mqtt` 가 넣는 `MQTT_PORT` 환경 변수가 앱 설정과 겹친다. ingest 에 `enableServiceLinks: false` 를 준다.
- keadm 이 까는 edge-eclipse-mosquitto 는 1883 이 겹친다. `edge-bus.sh up` 이 먼저 지운다.

## 6장 GitOps 와 레지스트리

- 엣지 containerd 2.2 는 `use_local_image_pull = true` 여야 certs.d 미러를 따른다. `infra/edge/entrypoint-edgecore.sh` 에 들어 있다.
- fleet 의 참조는 다이제스트로 고정한다. 망이 끊기면 엣지 미러가 태그를 상류에 묻느라 30초를 기다린다.
- 생성 ConfigMap 에 `argocd.argoproj.io/sync-options: Prune=false` 와 `compare-options: IgnoreExtraneous` 를 단다. Argo 가 옛 파드가 쓰는 ConfigMap 을 지우면 엣지 메타 저장소에서도 빠지고, 같은 이름이 다시 생겨도 KubeEdge 가 다시 내려보내지 않는다.
- Gitea 웹훅은 `GITEA__webhook__ALLOWED_HOST_LIST=10.43.0.0/16` 이 있어야 argocd-server 로 간다(`*.svc` 는 거부된다).
- Argo CD 를 kustomize 로 control 네임스페이스에 넣으면 ClusterRoleBinding subjects 의 네임스페이스는 바뀌지 않는다. 패치를 따로 둔다.
- Docker Desktop 데몬은 VM 안이라 Mac 127.0.0.1:15000 에 닿지 않는다. 이미지는 `apps/push-image.sh`(docker save → OCI 레이아웃 → oras cp)로 올린다.

## 7장 관측과 트리거

- Argo Events JetStream 스트림 복제 기본값 3 은 서버 1대에서 실패한다. EventBus `streamConfig: replicas: 1`. EventSource·Sensor 는 지우고 다시 만들어야 새 설정을 받는다.
- Sensor 의 argo submit 은 WorkflowTemplate get 권한이 필요하다.
- Evidently 0.7.23 은 pandas 3 에서 import 가 깨진다. pandas 2.3.3 으로 고정한다. 정수 열 이름은 수치 열로 보지 않으니 c0~c7 처럼 이름을 준다.
- 드리프트 창은 합성 신호 한 주기(1,200건)에 맞춘다. 어긋나면 위상 때문에 가짜 드리프트가 난다.
- Prometheus 3 은 설정 파일의 환경 변수를 external_labels 에서만 펼친다.

## 8~10장 IoT 루프

- 끝난 실행의 판정을 래치한 지표가 계속 나오면 알림이 firing 으로 남고 repeat_interval 마다 재학습 요청이 다시 생긴다. EdgeDrift 규칙에 「점수가 최근 2분 안에 바뀐 실행」 조건을 붙였다.
- 출고 컨트롤러의 MQTT client id 는 실행마다 달라야 한다. 같은 id 둘이면 브로커가 연결을 서로 빼앗아 메시지가 빠진다.

## 11~14장 비전 루프

- 엣지 Triton 은 서버 바이너리·ONNX Runtime 백엔드만 옮긴 경량 이미지다(`apps/triton-cpu`). Docker `--cpus 2` 에서 ORT 스레드 기본값(호스트 코어 수)이면 CFS 쿼터에 걸린다. intra_op 2 로 맞춘다.
- tritonclient.http 는 gevent 라 쓰는 스레드 안에서 클라이언트를 만든다.
- KubeEdge 는 API 객체를 먼저 지운다. DaemonSet 을 갈아끼우면 옛 컨테이너가 hostNetwork 포트를 잡고 있어 새 Triton 이 몇 번 재시작한다. hostNetwork 라 maxSurge 도 못 쓴다.
- ConfigMap 볼륨이 엣지에 반영되기까지 1분 넘게 걸린다(쿼터 변경 76.9초 실측).
- `fleet.py sync` 는 lab/fleet 으로 main 을 덮는다. Gitea 에서 병합한 파일은 lab/fleet 에도 옮겨 둔다.

## 15~17장 LLM 루프

- KEDA 2.19.0 이 K3s v1.32 를 시험 범위에 넣는 마지막 줄이다.
- 엣지 Zot onDemand 동기화는 2.78GB GGUF 블롭을 요청 시간 안에 못 옮긴다. 그 레포만 주기 동기화(pollInterval 2m)로 둔다.
- llama.cpp b12329 의 옵션 이름은 `--no-mmap` 이 아니라 `--load-mode none` 이다. 기본 mmap 은 엣지 VM 메모리를 압박하고, load-mode none 에서는 프롬프트 캐시와 체크포인트가 쌓여 OOM 이 난다. `--cache-ram 256 --ctx-checkpoints 4` 로 둔다.
- 경험 규칙 정리를 ADD/MODIFY/DELETE 연산으로 받으면 정리자가 편집 지침 자체를 규칙으로 넣는다. 목록 전체를 다시 쓰게 한다.

## 확인하지 못한 것

- GPU 컨테이너가 끝날 때 `ERROR: driverInitFileInfo 599 result=11` 등 세 줄이 찍힌다. 결과에는 영향이 없었고 원인은 보지 않았다.
- NanoMQ 0.25.7 소스는 취소분을 캐시에 넣는 코드가 있는데도 감지 전 취소분이 사라지는 이유를 소스로 확인하지 않았다.
