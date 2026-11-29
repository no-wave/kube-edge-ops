"""15장 검증 계단 한 바퀴 — 과제 생성 → L0(동기) → Kafka → L1 워커(비동기) → 결과·L2 대기열 수거.

클러스터 안(Job, 이미지 cl-al-ops/judge)에서 돈다. Mac 에서는 run_ladder.py 가 이 Job 을 띄운다.
L0 는 엣지에서 도는 계단이지만 이 실행에서는 같은 코드를 Job 안에서 돌린다(엣지 배치는 16장 이후).

라우팅
  L0 pass                → L1 로 보낸다(route=l0-pass)
  L0 fail                → 바로 탈락. 단 AUDIT_RATE 비율은 L1 에도 보내 L0·L1 일치도를 잰다(route=audit)
최종 판정(계단): L0 fail → fail, L0 pass → L1 판정. L1 오류는 보류(hold)로 센다.

마지막 줄에 "RESULT {json}" 을 찍는다. run_ladder.py 가 그 줄을 받아 저장한다.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import time
import urllib.request
from collections import Counter, defaultdict

from confluent_kafka import Consumer, Producer, TopicPartition

import l0
import l1
import tasks as T

BOOT = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
T_REQ, T_RES, T_HITL = "llm-judge-requests", "llm-judge-results", "llm-hitl-queue"


def solve_with_llm(task: T.Task) -> str:
    """--source vllm: 같은 vLLM 을 풀이 모델로 써서 후보를 만든다.
    judge 와 같은 모델이라 자기선호 편향이 생길 수 있다(본문에서 다룬다)."""
    body = {"model": l1.JUDGE_MODEL, "temperature": 0.7, "max_tokens": 256,
            "chat_template_kwargs": {"enable_thinking": False},
            "messages": [{"role": "user", "content": f"{task.instruction}\n\n{task.input}"}]}
    req = urllib.request.Request(l1.JUDGE_URL, data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.load(r)["choices"][0]["message"]["content"]


def end_offsets(c: Consumer, topic: str) -> list[TopicPartition]:
    md = c.list_topics(topic, timeout=10).topics[topic]
    tps = []
    for p in md.partitions:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, hi))
    return tps


def pct(xs: list[float], q: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))], 4)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=60)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--audit-rate", type=float, default=1.0)
    ap.add_argument("--source", choices=["perturb", "vllm"], default="perturb")
    ap.add_argument("--with-reference", action="store_true")
    ap.add_argument("--timeout", type=float, default=600)
    ap.add_argument("--run-id", default=None)
    a = ap.parse_args()
    run_id = a.run_id or f"ch15-{int(time.time())}-s{a.seed}"
    rng = random.Random(a.seed + 7)

    # 1) 과제·후보
    tasks = T.generate(a.n, a.seed)
    if a.source == "perturb":
        crng = random.Random(a.seed + 1_000_003)
        cands = [T.make_candidate(t, crng) for t in tasks]
    else:
        cands = [{"task_id": t.id, "err": None, "text": solve_with_llm(t)} for t in tasks]
    truth = {t.id: T.is_correct(t, c["text"]) for t, c in zip(tasks, cands)}

    # 결과 토픽의 지금 끝 위치를 먼저 잡아 둔다(이 실행분만 읽는다)
    rc = Consumer({"bootstrap.servers": BOOT, "group.id": f"ladder-{run_id}", "enable.auto.commit": False})
    starts = {tp: end_offsets(rc, tp) for tp in (T_RES, T_HITL)}

    # 2) L0(동기) → 라우팅 → Kafka
    p = Producer({"bootstrap.servers": BOOT, "acks": "all", "linger.ms": 5})
    l0_res, l0_us, sent = {}, [], {}
    t_l0 = time.perf_counter()
    for t, c in zip(tasks, cands):
        td = t.to_dict()
        s = time.perf_counter()
        r = l0.check(td, c["text"])
        l0_us.append((time.perf_counter() - s) * 1e6)
        l0_res[t.id] = r
        route = "l0-pass" if r["verdict"] == "pass" else ("audit" if rng.random() < a.audit_rate else None)
        if route is None:
            continue
        task_msg = {k: td[k] for k in ("id", "kind", "instruction", "input")}
        if a.with_reference:
            task_msg["gold"] = td["gold"]
        msg = {"run_id": run_id, "task": task_msg, "text": c["text"], "l0": r, "route": route,
               "ts_sent": time.time()}
        p.produce(T_REQ, key=f"{run_id}/{t.id}".encode(), value=json.dumps(msg, ensure_ascii=False).encode())
        sent[t.id] = route
    p.flush(30)
    l0_wall = time.perf_counter() - t_l0
    t_sent = time.time()
    print(f"[{run_id}] 과제 {a.n}건, L0 {l0_wall*1000:.1f}ms, L1 로 {len(sent)}건 보냄", flush=True)

    # 3) 결과 수거
    rc.assign(starts[T_RES])
    res: dict[str, dict] = {}
    dup = 0
    deadline = time.time() + a.timeout
    while len(res) < len(sent) and time.time() < deadline:
        m = rc.poll(1.0)
        if m is None or m.error():
            continue
        v = json.loads(m.value())
        if v["run_id"] != run_id:
            continue
        if v["task_id"] in res:
            dup += 1
        res[v["task_id"]] = v
    t_all = time.time()
    rc.assign(starts[T_HITL])
    hitl = {}
    idle = 0
    while idle < 3:
        m = rc.poll(1.0)
        if m is None:
            idle += 1
            continue
        if m.error():
            continue
        v = json.loads(m.value())
        if v["run_id"] == run_id:
            hitl[v["task_id"]] = v
    rc.close()

    # 4) 집계
    by_err = defaultdict(Counter)
    final = {}
    for t, c in zip(tasks, cands):
        r0 = l0_res[t.id]["verdict"]
        r1 = res.get(t.id, {}).get("l1", {}).get("verdict")
        if r0 == "fail":
            f = "fail"
        else:
            f = r1 if r1 in ("pass", "fail") else "hold"
        final[t.id] = f
        e = c["err"] if c["err"] is not None else ("none" if truth[t.id] else "wrong")
        by_err[f"{t.kind}/{e}"][f"L0={r0},L1={r1},final={f}"] += 1

    def conf(pred: dict[str, str]) -> dict:
        tp = sum(1 for k, v in pred.items() if v == "pass" and truth[k])
        fp = sum(1 for k, v in pred.items() if v == "pass" and not truth[k])
        fn = sum(1 for k, v in pred.items() if v != "pass" and truth[k])
        tn = sum(1 for k, v in pred.items() if v != "pass" and not truth[k])
        return {"tp": tp, "fp": fp, "fn": fn, "tn": tn,
                "precision": round(tp / (tp + fp), 4) if tp + fp else None,
                "recall": round(tp / (tp + fn), 4) if tp + fn else None,
                "accuracy": round((tp + tn) / len(pred), 4) if pred else None}

    l1_only = {k: v["l1"]["verdict"] for k, v in res.items()}
    lat = [v["l1"]["latency_s"] for v in res.values() if "latency_s" in v["l1"]]
    e2e = [v["ts_done"] - v["ts_sent"] for v in res.values()]
    queue = [v["ts_start"] - v["ts_sent"] for v in res.values()]
    result = {
        "run_id": run_id, "n": a.n, "seed": a.seed, "source": a.source, "audit_rate": a.audit_rate,
        "with_reference": a.with_reference, "rubric": l1.RUBRIC_VERSION, "judge_model": l1.JUDGE_MODEL,
        "truth_correct": sum(truth.values()),
        "l0": {"pass": sum(r["verdict"] == "pass" for r in l0_res.values()),
               "fail_codes": dict(Counter(r["code"] for r in l0_res.values() if r["verdict"] == "fail")),
               "us_p50": pct(l0_us, 0.5), "us_p99": pct(l0_us, 0.99), "wall_ms": round(l0_wall * 1000, 2),
               "confusion": conf({k: v["verdict"] for k, v in l0_res.items()})},
        "l1": {"sent": len(sent), "received": len(res), "duplicates": dup,
               "routes": dict(Counter(sent.values())),
               "verdicts": dict(Counter(l1_only.values())),
               "errors": sum(v == "error" for v in l1_only.values()),
               "inconsistent": sum(1 for v in res.values() if v["l1"].get("consistency") is False),
               "latency_s_p50": pct(lat, 0.5), "latency_s_p95": pct(lat, 0.95),
               "queue_s_p50": pct(queue, 0.5), "e2e_s_p50": pct(e2e, 0.5), "e2e_s_max": pct(e2e, 1.0),
               "drain_s": round(t_all - t_sent, 2),
               "workers": dict(Counter(v["worker"] for v in res.values())),
               "prompt_tokens": sum(v["l1"].get("prompt_tokens", 0) for v in res.values()),
               "completion_tokens": sum(v["l1"].get("completion_tokens", 0) for v in res.values()),
               "confusion_on_sent": conf({k: v for k, v in l1_only.items()})},
        "l0_l1_agreement": {
            "both": len(res), "agree": sum(1 for v in res.values() if v["agree"]),
            "l0_pass_l1_fail": sum(1 for v in res.values() if v["l0"]["verdict"] == "pass" and v["l1"]["verdict"] == "fail"),
            "l0_fail_l1_pass": sum(1 for v in res.values() if v["l0"]["verdict"] == "fail" and v["l1"]["verdict"] == "pass"),
        },
        "l2": {"hitl_queued": len(hitl), "why": dict(Counter(v["why"] for v in hitl.values())),
               "hitl_truth_correct": sum(truth[k] for k in hitl)},
        "ladder": {"final": dict(Counter(final.values())), "confusion": conf(final)},
        "by_kind_err": {k: dict(v) for k, v in sorted(by_err.items())},
        "complete": len(res) == len(sent),
    }
    print("RESULT " + json.dumps(result, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
