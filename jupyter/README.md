# 장별 실습 노트북

책의 장마다 실행 결과가 담긴 노트북을 하나씩 둔다. 파일 이름은 `NN_<영문_제목>.ipynb`(단어 첫 글자 대문자, 밑줄로 잇기).

## 실행 환경
- Mac 에서 `uv venv jupyter/.venv && uv pip install --exclude-newer 2026-11-13 -r jupyter/requirements.txt`, 커널 이름 `cl-al-ops`.
- 클러스터에 붙는 셀은 SSH 터널(`lab/infra/edge/tunnel.sh up`)과 `~/.kube/cl-al-ops.yaml` 이 있어야 돈다. Prometheus 는 `http://127.0.0.1:19090`.
- 경로는 `jupyter/` 기준 상대 경로(`../lab/...`)로 쓴다. 그림은 `jupyter/out/` 에 저장한다.

## 노트북이 하는 일과 하지 않는 일
- 장의 실습 코드(lab/code/chNN, lab/apps)를 불러 쓰거나 그대로 옮겨 작은 크기로 직접 돌린다(예: PSI·K-S·ADWIN 계산, L0 검증, 손상 생성, ONNX 추론, 해시 임베딩 검색).
- 클러스터에는 읽기만 한다(kubectl get, Prometheus 질의, Zot 매니페스트 조회, cosign 공개 키 검증). 배포·삭제·망 단절은 하지 않는다.
- 몇 분~몇 시간 걸리는 종단 실측(e2e 스크립트, GPU TrainJob, vLLM 평가)은 다시 돌리지 않는다. 그 셀은 실행 명령을 `RUN_E2E = False` 아래에 두고, 실측이 남긴 `lab/results/chNN/*.json` 을 읽어 표와 그림을 만든다. 원고의 숫자와 노트북의 숫자는 같은 JSON 에서 나온다.
- 모든 셀을 위에서부터 실행한 상태로 저장한다(`jupyter nbconvert --to notebook --execute --inplace`).
