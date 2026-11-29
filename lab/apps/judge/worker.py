"""L1 judge 워커 — Kafka 에서 채점 요청을 받아 vLLM judge 로 채점하고 결과를 낸다(중앙·비동기).

  llm-judge-requests  ← L0 를 통과한 후보와 감사 표본(L0 탈락분 일부). 값: 아래 REQ 형식
  llm-judge-results   → 채점 결과(L0·L1 판정을 함께 싣는다)
  llm-hitl-queue      → L0·L1 판정이 갈린 건(L2 사람 검수 대기열)

REQ = {"run_id", "task": {id, kind, instruction, input[, gold]}, "text", "l0": {...}, "route", "ts_sent"}
  task.gold 는 WITH_REFERENCE=1 대조 실험 때만 실려 온다. 오류 종류(err) 같은 정답 표지는 절대 싣지 않는다.

소비자 그룹은 l1-judge 다. KEDA 가 이 그룹의 지연(lag)으로 워커 수를 0~N 으로 조절한다.
오프셋은 결과를 낸 뒤 커밋한다(최소 한 번 처리). 같은 요청이 두 번 채점될 수 있으므로
하류는 (run_id, task_id) 로 중복을 거른다.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import time
from concurrent.futures import ThreadPoolExecutor

from confluent_kafka import Consumer, Producer

import l1

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
T_REQ = os.environ.get("TOPIC_REQUESTS", "llm-judge-requests")
T_RES = os.environ.get("TOPIC_RESULTS", "llm-judge-results")
T_HITL = os.environ.get("TOPIC_HITL", "llm-hitl-queue")
GROUP = os.environ.get("GROUP", "l1-judge")
BATCH = int(os.environ.get("BATCH", "32"))          # 한 번에 꺼내는 최대 건수
CONCURRENCY = int(os.environ.get("CONCURRENCY", "16"))  # vLLM 에 동시에 보내는 요청 수
HOST = socket.gethostname()

running = True


def _stop(*_):
    global running
    running = False


def score(req: dict) -> tuple[dict, dict | None]:
    t_start = time.time()
    try:
        r1 = l1.judge(req["task"], req["text"], with_reference="gold" in req["task"])
    except Exception as e:  # judge 장애는 결과에 남기고 넘어간다(재시도는 하류 정책)
        r1 = {"verdict": "error", "error": f"{type(e).__name__}: {e}"[:300]}
    l0v = req["l0"]["verdict"]
    res = {
        "run_id": req["run_id"], "task_id": req["task"]["id"], "kind": req["task"]["kind"],
        "route": req["route"], "l0": req["l0"], "l1": r1,
        "agree": r1["verdict"] == l0v,
        "ts_sent": req["ts_sent"], "ts_start": t_start, "ts_done": time.time(), "worker": HOST,
    }
    hitl = None
    if r1["verdict"] in ("pass", "fail") and r1["verdict"] != l0v:
        hitl = {
            "run_id": req["run_id"], "task_id": req["task"]["id"], "kind": req["task"]["kind"],
            "instruction": req["task"]["instruction"], "input": req["task"]["input"], "text": req["text"],
            "l0": req["l0"], "l1": {k: r1.get(k) for k in ("verdict", "scores", "reason", "rubric")},
            "why": "l0_pass_l1_fail" if l0v == "pass" else "l0_fail_l1_pass",
            "ts_enqueued": time.time(),
        }
    return res, hitl


def main() -> None:
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    c = Consumer({"bootstrap.servers": BOOT, "group.id": GROUP, "enable.auto.commit": False,
                  "auto.offset.reset": "earliest", "max.poll.interval.ms": 600000})
    p = Producer({"bootstrap.servers": BOOT, "acks": "all", "linger.ms": 5})
    c.subscribe([T_REQ])
    pool = ThreadPoolExecutor(max_workers=CONCURRENCY)
    print(f"l1-judge worker {HOST} 시작: {T_REQ} → {T_RES}, 불일치 → {T_HITL}, 동시 {CONCURRENCY}", flush=True)
    done = 0
    while running:
        msgs = c.consume(num_messages=BATCH, timeout=1.0)
        reqs = []
        for m in msgs:
            if m.error():
                print("kafka 오류:", m.error(), flush=True)
                continue
            reqs.append(json.loads(m.value()))
        if not reqs:
            continue
        for res, hitl in pool.map(score, reqs):
            key = f"{res['run_id']}/{res['task_id']}".encode()
            p.produce(T_RES, key=key, value=json.dumps(res, ensure_ascii=False).encode())
            if hitl:
                p.produce(T_HITL, key=key, value=json.dumps(hitl, ensure_ascii=False).encode())
        if p.flush(30) != 0:
            raise RuntimeError("결과를 Kafka 에 다 쓰지 못했다")
        c.commit(asynchronous=False)
        done += len(reqs)
        print(f"채점 {len(reqs)}건(누적 {done})", flush=True)
    c.close()


if __name__ == "__main__":
    main()
