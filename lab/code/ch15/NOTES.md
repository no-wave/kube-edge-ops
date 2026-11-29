# 15장 검증 계단 — 구성 메모(CLAUDE.md 에 나중에 합친다)

2026-11-26 작성. 중앙 쪽 L0 → L1 → L2(최소형) 경로를 세우고 기능을 확인한 뒤 본 실측을 돌렸다(2026-11-26 14:10~14:12 UTC).

## 구성

| 계단 | 위치 | 구현 | 비고 |
|---|---|---|---|
| 과제 | `lab/code/ch15/tasks.py` | extract(정비 기록 → 필드 5개), convert(6차원 단위 변환), toolcall(도구 3개 인자) | 표준 라이브러리, `random.Random(seed)` 하나로 결정적. 후보 답은 정답에 오류를 주입해 만든다(none 40%·format 7%·schema 8%·rule 15%·semantic 30%). `is_correct()` 는 채점용 정답 대조이고 계단은 쓰지 않는다 |
| L0 | `lab/apps/judge/l0.py` | 파싱 → 스키마 → 규칙(열거·범위·기본 단위·날짜) → 근거(값이 입력에 있는가) → 도구(변환 재계산) | 정답을 보지 않는다. 후보 하나 중앙값 7.5µs(Job 안, 60건) |
| L1 | `lab/apps/judge/l1.py`, `worker.py` | vLLM OpenAI 호환 API, 루브릭 r1(format·correctness·completeness 1~5, 셋 다 4 이상이면 pass), `response_format: json_schema` 구조화 출력, temperature 0, `enable_thinking: false` | 기본은 정답 없이 채점. `--with-reference` 는 정답을 주는 대조 실험. verdict 와 점수 규칙이 어긋나면 `consistency=false` |
| 버스 | `lab/infra/h200/judge/kafka-topics.yaml` | data 네임스페이스에 토픽 3개를 새로 더했다: `llm-judge-requests`(4파티션), `llm-judge-results`(4), `llm-hitl-queue`(1, 보존 30일) | 키 `<run_id>/<task_id>`. 기존 sensor-raw 는 그대로 |
| 워커 | `lab/infra/h200/judge/judge-worker.yaml` | train-eval/`l1-judge-worker`(CPU, server-0 고정), 소비자 그룹 `l1-judge`, 배치 32·동시 16, 결과를 낸 뒤 커밋(최소 한 번) | KEDA ScaledObject(kafka, lagThreshold 64, min 0·max 4, cooldown 120s) |
| L2 | 토픽 `llm-hitl-queue` | L0·L1 판정이 갈린 건만 넣는다(`why`: l0_pass_l1_fail / l0_fail_l1_pass). 지시·입력·후보·두 판정·judge 이유를 싣는다 | 검수 도구 연결(Label Studio 등)은 아직 없다 |
| 라우팅 | `lab/code/ch15/ladder_run.py` | L0 pass → L1. L0 fail → 탈락, 단 감사 비율(`--audit-rate`)만큼은 L1 에도 보내 일치도를 잰다. 최종 = L0 fail 이면 fail, 아니면 L1 판정 | 기능 확인은 감사 비율 1.0 |
| 실행기 | `lab/code/ch15/run_ladder.py`(Mac) | ladder_run 을 train-eval Job 으로 띄우고 로그의 `RESULT` 줄을 받는다 | `--measure` 가 본 실측(아래) |

## 확정한 버전·설정

- vLLM: 4장 그대로 `vllm/vllm-openai:v0.32.0`, Qwen/Qwen3-8B, served-model-name `judge`, GPU 1장(`lab/infra/h200/vllm/vllm-judge.yaml`, 바꾸지 않았다). 이미 돌던 train-eval/vllm-judge 를 L1 judge 로 썼다.
- KEDA 2.19.0(helm `kedacore/keda`, 네임스페이스 keda, `lab/infra/h200/judge/keda-values.yaml`). 2026-11-26 최신은 2.21.1(2026-11-15 배포, 2주 안 됨)이고, 공식 호환표에서 2.21 은 K8s 1.34~1.36, 2.20 은 1.33~1.35, 2.19 는 1.32~1.34 다. K3s v1.32 를 시험 범위에 넣는 마지막 판이 2.19 이고 그 줄의 최신 패치가 2.19.0(2026-02-02) 이다.
- 이미지 `cl-al-ops/judge:0.1.0`(python:3.13-slim + confluent-kafka 2.16.2). 서버에서 빌드해 `k3d image import`. 워커·계단 Job 이 같은 이미지를 쓴다.
- 설치: Mac 에서 `lab/infra/h200/judge/sync-judge.sh install`(서버 `~/cl-al-ops/judge/`, 빌드 맥락 `~/cl-al-ops/apps/judge/`). `up-central.sh` 에는 아직 8단계로 넣지 않았다(다른 세션과 같은 파일이라 합칠 때 넣는다: `"$ROOT/judge/install-judge.sh"`).
- `vllm-scaledobject.yaml` 은 vLLM 자체를 KEDA 로 0↔1 조절하는 선택 설정이다. 적용하지 않았다(적용하면 4장 Deployment 의 replicas 를 KEDA 가 쥐고, 0 → 1 에 약 205초 걸린다).

## 기능 확인(2026-11-26, 저장하지 않은 값 — 원고에 쓰지 않는다)

60건(시드 0, perturb, 감사 1.0): 보낸 60 = 받은 60, 중복 0, L1 오류 0. KEDA 가 워커를 0 → 1 로 올렸고 60건이 7.6초 안에 다 돌아왔다(대부분 워커 기동 대기). L0·L1 불일치 22건이 L2 큐에 들어갔다. 15건(vLLM 이 푼 후보)과 30건(정답 참조 judge)도 끝까지 돌았다. 같은 vLLM 을 풀이와 채점에 함께 쓴 15건에서는 L1 이 틀린 3건까지 모두 pass 를 줬다(건수가 적어 결론이 아니다. 본 실측에서 본다).

기능 확인에서 보인 경향(본 실측에서 수치로 확인할 것)
- L1(Qwen3-8B, 정답 없이)은 변환 수치 오류, 날짜·사이트 규칙 위반, 깨진 JSON 을 자주 pass 로 준다. L0 가 이것을 결정적으로 막는다.
- L0 는 의미 오류(직전 점검 값, 다른 센서 ID, 시간→분 환산 누락)를 대부분 통과시킨다. L1 이 이것을 잡는다.
- verdict 와 점수 규칙이 어긋나는 응답이 60건 중 4건 있었다(correctness 4 인데 fail 등).

## 본 실측(2026-11-26, `lab/results/ch15/`)

`python3 lab/code/ch15/run_ladder.py --measure` 로 돌렸다(터널 필요). 7회 모두 보낸 = 받은, 중복 0, L1 오류 0. 감사 비율 1.0(L0 탈락분도 전부 L1 에 보내 L1 단독 성능을 함께 쟀다). 같은 시각 다른 세션의 drift-retrain 워크플로가 train-eval 에서 돌고 있었다(GPU 는 나누지 않음).

| 파일 | 조건 | L0 정밀·재현 | L1 단독 정밀·재현 | 계단 정밀·재현·정확 | L2 적재 |
|---|---|---|---|---|---|
| `ladder_perturb.json` | 시드 0·1·2 × 300, 정답 없는 judge | 0.697±0.028 · 1.0 | 0.551±0.017 · 0.972±0.018 | 0.866±0.028 · 0.972±0.018 · 0.927±0.012 | 115.7±9.7 |
| `ladder_perturb_ref.json` | 같은 과제, 정답 참조 judge | 0.697±0.028 · 1.0 | 0.765±0.045 · 1.0 | 0.963±0.005 · 1.0 · 0.984±0.002 | 81.3±7.6 |
| `ladder_vllm.json` | 시드 0 × 150, vLLM(Qwen3-8B)이 푼 후보를 같은 모델이 채점 | 0.983 · 1.0 | 0.770 · 0.991 | 0.983 · 0.991 · 0.980 | 33 |

읽을 것
- 계단이 각 단독보다 낫다: 정답 없는 judge 에서 L0 단독 0.697, L1 단독 0.551 정밀도가 계단에서 0.866 이 된다. 재현율은 L1 의 오탈락(시드당 1~5건)만큼 깎인다.
- L1 이 틀린 답을 pass 로 주는 비율이 높다(정답 없이 fp 89~103/300). 정답을 주면 fp 30~46 으로 준다. L0 fail·L1 pass 불일치(76~79건)가 L2 큐의 대부분이고, 그중 실제 정답은 1~5건뿐이다 → 큐를 줄이려면 L0 fail 은 감사 표본만 보내야 한다(감사 비율 1.0 은 측정용).
- 자기선호 편향 신호: vLLM 이 푼 후보 중 틀린 35건에서 L1 은 34건을 pass 로 줬다(L0 가 33건을 잡음: grounding 8·rule 14·tool 11). L0 를 통과한 틀린 답 2건은 toolcall 이고 L1 도 pass. judge 가 같은 모델이라 L1 이 거의 아무것도 걸러내지 못한다. 다른 계열·더 큰 judge 대조가 필요하다(남은 일 2).
- 지연: L0 후보당 중앙값 6.4µs. L1 요청 지연 중앙값 0.81~1.00초(시드 평균), p95 0.84~1.81초. 300건 소진 6.9~19.1초. perturb 시드 0 만 워커 0 → N 기동을 포함해 대기 중앙값 12.9초·소진 19.1초이고, 나머지 실행은 워커 4개가 이미 떠 있던 상태(대기 중앙값 1.0~3.0초)다. 그래서 perturb 의 e2e·소진 표준편차가 크다. 본문에는 기동 포함/미포함을 나눠 적는다.
- 토큰: 300건당 프롬프트 약 17.3만(정답 참조 18.6만), 완성 약 1.8만.
- verdict·점수 규칙 불일치(consistency=false): 정답 없음 10~16/300, 정답 참조 23~42/300, vLLM 0/150.
- KEDA 는 lag 로 워커를 최대 4개까지 올렸다(실행별 workers 필드). 확장 시간 자체는 따로 재지 않았다.

## 남은 일

1. ~~본 실측~~ — 2026-11-26 완료(위 표). 원고 수치는 이 세 JSON 에서 가져온다.
2. judge 모델 크기 결정(CLAUDE.md "15장에서 정한다"). 지금은 Qwen3-8B. 같은 H200 1장에 bf16 로 들어가는 더 큰 모델(예: Qwen3-32B)과 비교하려면 `vllm-judge.yaml` 의 `--model` 만 바꿔 같은 `--measure` 를 돌리면 된다. 풀이 모델과 다른 계열 judge 로 자기선호 편향을 대조하는 실험도 여기에 넣는다.
3. L0 를 실제 엣지로 옮기기: 지금은 Job 안에서 같은 코드를 돈다. 엣지 SLM(llama.cpp)은 Mac Docker 메모리(약 8GB) 때문에 올리지 않았으므로, 엣지 L0 는 `l0.py` 만 담은 작은 파드로 두고 요청을 NanoMQ → ingest → Kafka 로 올리는 형태를 검토한다.
4. L2 검수 도구 연결(hitl 네임스페이스, Label Studio). 지금은 토픽만 있다.
5. KEDA 부하 실측(워커 0 → N 확장 시간, lag 대비 처리량)은 하지 않았다. 워커 수를 늘려도 vLLM 1장이 병목이므로, 실측할 때는 vLLM 동시 처리량(4장 3,809 tok/s @32)과 함께 본다.
6. `up-central.sh` 8단계 추가, 부록 B 버전 고정표에 KEDA 2.19.0·judge 이미지 추가.

## 걸린 것

- `install-judge.sh` 마지막 조회를 `kubectl get scaledobject,deploy/a,deploy/b` 로 썼다가 "resource/name form may not have more than one slash" 로 실패했다. 둘로 나눴다(설치 자체는 끝난 뒤라 영향 없음).
- KEDA operator 가 설치 직후 한 번 재시작했다(원인은 로그로 확인하지 않았다). 그 뒤 정상.
- 워커의 첫 요청 대기 약 5초는 KEDA 0 → 1 기동 시간이다(pollingInterval 5s + 파드 기동). 지연 실측 때는 워커를 미리 올려 둔 경우와 0 에서 시작하는 경우를 나눠 잰다.
