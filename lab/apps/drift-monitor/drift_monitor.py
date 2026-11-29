"""중앙 드리프트 감시 — Kafka sensor-raw 를 읽어 사이트·실행(run)별로 Evidently DataDriftPreset 을 돌린다.

기준(reference): 실행마다 seq 0 부터 REF_ROWS 건(정상 구간이라고 본다)
현재(current): 가장 최근 WINDOW 건. 합성 신호 주기가 60초(초당 20건이면 1,200건)라 WINDOW 를 한 주기로 맞춰야
               창 위상 때문에 생기는 가짜 드리프트가 없다
평가 주기: 새 seq 가 STEP 건 쌓일 때마다 한 번. METHODS 의 검정 방법마다 따로 돌린다(기본 wasserstein, psi)
  wasserstein(정규화 Wasserstein 거리, 임계 0.1)은 Evidently 가 행 1,000 건 넘는 수치 열에 고르는 기본값이다.
  사인 신호처럼 분포 폭을 신호가 정하는 열에서는 잡음 분산이 3배로 늘어도 0.096 에 그쳐 놓친다. psi 는 잡는다
지표(:9100/metrics)
  cl_al_ops_drift_share{site,run,method}  드리프트로 판정된 열 비율(Evidently DriftedColumnsCount.share)
  cl_al_ops_drift_columns{site,run,method} 드리프트 열 수
  cl_al_ops_drift_window_last_seq{site,run}
  cl_al_ops_drift_window_edge_ts_seconds{site,run}  창 마지막 메시지의 엣지 발행 시각
  cl_al_ops_drift_eval_seconds            평가 한 번 걸린 시간
로그: EVAL {...} 한 줄(측정 코드가 읽는다)
"""
import json
import os
import time

import numpy as np
import pandas as pd
from confluent_kafka import Consumer
from evidently import Report
from evidently.presets import DataDriftPreset
from prometheus_client import Counter, Gauge, Histogram, start_http_server

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "sensor-raw")
REF_ROWS = int(os.environ.get("REF_ROWS", "2400"))
WINDOW = int(os.environ.get("WINDOW", "1200"))
STEP = int(os.environ.get("STEP", "200"))
MIN_FILL = float(os.environ.get("MIN_FILL", "0.95"))   # 창 안에 이만큼 이상 와 있어야 평가한다
IDLE_S = float(os.environ.get("IDLE_S", "300"))         # 이만큼 조용한 실행은 지표에서 뺀다
METHODS = [m for m in os.environ.get("METHODS", "wasserstein,psi").split(",") if m]

L = ["site", "run"]
LM = ["site", "run", "method"]
SHARE = Gauge("cl_al_ops_drift_share", "드리프트 열 비율", LM)
COLS = Gauge("cl_al_ops_drift_columns", "드리프트 열 수", LM)
LAST = Gauge("cl_al_ops_drift_window_last_seq", "평가 창의 마지막 seq", L)
EDGE_TS = Gauge("cl_al_ops_drift_window_edge_ts_seconds", "평가 창 마지막 메시지의 엣지 발행 시각", L)
EVAL_S = Histogram("cl_al_ops_drift_eval_seconds", "평가 한 번 걸린 시간", ["method"], buckets=(0.05, 0.1, 0.2, 0.5, 1, 2, 5))
MSGS = Counter("cl_al_ops_drift_messages_total", "읽은 메시지", ["site"])


class Run:
    def __init__(self) -> None:
        self.rows: dict[int, list[float]] = {}
        self.ts: dict[int, int] = {}
        self.ref: pd.DataFrame | None = None
        self.max_seq = -1
        self.next_eval = REF_ROWS + WINDOW - 1
        self.seen = time.time()


def frame(rows: list[list[float]]) -> pd.DataFrame:
    a = np.asarray(rows, dtype=np.float64)
    return pd.DataFrame(a, columns=[f"c{i}" for i in range(a.shape[1])])


def evaluate(key: tuple[str, str], r: Run) -> None:
    hi = r.max_seq
    seqs = [s for s in range(hi - WINDOW + 1, hi + 1) if s in r.rows]
    if len(seqs) < MIN_FILL * WINDOW:
        return
    cur = frame([r.rows[s] for s in seqs])
    site, run = key
    out = {}
    for method in METHODS:
        t0 = time.perf_counter()
        d = Report([DataDriftPreset(method=method)]).run(cur, r.ref).dict()
        dt = time.perf_counter() - t0
        EVAL_S.labels(method).observe(dt)
        summary = d["metrics"][0]["value"]
        # 열별 판정: 거리 방법(wasserstein·psi 등)은 값 ≥ 임계, p-value 방법(ks 등)은 값 < 임계가 드리프트다
        scores, drifted = {}, []
        for m in d["metrics"][1:]:
            cfg = m.get("config", {})
            if not cfg.get("type", "").endswith("ValueDrift"):
                continue
            v, thr = float(m["value"]), float(cfg["threshold"])
            scores[cfg["column"]] = round(v, 4)
            if (v < thr) if cfg.get("method") in ("ks", "chisquare", "z", "fisher_exact", "mannw", "t_test") else (v >= thr):
                drifted.append(cfg["column"])
        SHARE.labels(site, run, method).set(summary["share"])
        COLS.labels(site, run, method).set(summary["count"])
        out[method] = {"share": summary["share"], "count": summary["count"], "eval_s": round(dt, 3),
                       "drifted": drifted, "scores": scores}
    LAST.labels(site, run).set(hi)
    EDGE_TS.labels(site, run).set(r.ts[hi] / 1e9)
    print("EVAL " + json.dumps({"t_ns": time.time_ns(), "site": site, "run": run, "last_seq": hi,
                                "edge_ts_ns": r.ts[hi], "rows": len(seqs), "methods": out}), flush=True)
    # 오래된 행은 버린다(기준은 따로 들고 있다)
    for s in [s for s in r.rows if s <= hi - WINDOW]:
        r.rows.pop(s)
        r.ts.pop(s, None)


def main() -> None:
    start_http_server(9100)
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "drift-monitor", "auto.offset.reset": "latest",
                  "enable.auto.commit": True})
    c.subscribe([TOPIC])
    runs: dict[tuple[str, str], Run] = {}
    print(f"START window={WINDOW} ref={REF_ROWS} step={STEP} methods={METHODS}", flush=True)
    last_gc = time.time()
    while True:
        msg = c.poll(0.5)
        if msg is not None and msg.error() is None:
            b = json.loads(msg.value())
            key = (b["site"], b["run"])
            r = runs.setdefault(key, Run())
            s = b["seq"]
            r.rows[s] = b["values"]
            r.ts[s] = b["ts_ns"]
            r.max_seq = max(r.max_seq, s)
            r.seen = time.time()
            MSGS.labels(b["site"]).inc()
            if r.ref is None and r.max_seq >= REF_ROWS - 1:
                have = [q for q in range(REF_ROWS) if q in r.rows]
                if len(have) >= MIN_FILL * REF_ROWS:
                    r.ref = frame([r.rows[q] for q in have])
                    print("REF " + json.dumps({"site": key[0], "run": key[1], "rows": len(have)}), flush=True)
            if r.ref is not None and r.max_seq >= r.next_eval:
                evaluate(key, r)
                r.next_eval = r.max_seq + STEP
        if time.time() - last_gc > 30:
            for key in [k for k, r in runs.items() if time.time() - r.seen > IDLE_S]:
                runs.pop(key)
                for g in (LAST, EDGE_TS):
                    try:
                        g.remove(*key)
                    except KeyError:
                        pass
                for g in (SHARE, COLS):
                    for method in METHODS:
                        try:
                            g.remove(*key, method)
                        except KeyError:
                            pass
            last_gc = time.time()


if __name__ == "__main__":
    main()
