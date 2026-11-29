"""엣지 경량 재학습(edge-retrain) — 드리프트가 정상으로 확인되면 엣지에서 모델을 다시 맞추고 가중치 Δ 만 올린다.

흐름(센서·실행별, 실행마다 한 번)
  1. select 의 감지 이벤트(local/events/drift)를 받는다. 감지 seq 를 S 라 한다
  2. S 뒤 첫 구간 경계부터 CONFIRM_SEGS 개 qc 라벨(local/labels/#)을 기다린다
     - 전부 normal 이면 "새 정상"으로 본다. 하나라도 fault 면 고장이므로 재학습하지 않는다(rejected)
  3. 그 구간들의 원시 행(링 버퍼)으로 PCA 오토인코더를 다시 맞춘다(6장 모델과 같은 꼴: mu, W(8×3))
     W 는 직교 프로크루스테스로 옛 W 에 맞춰 돌린다. 투영 W Wᵀ 는 그대로이고 Δ 만 작아진다
  4. Δ = (mu_new - mu_old, W_new - W_old) 와 엣지 평가(같은 행에서 옛·새 모델 점수와 임계값 초과 비율)를
     updates/<센서> 로 낸다(브리지가 중앙 edge/<site>/updates/<센서> 로 넘긴다). 원시 행은 올리지 않는다
기준 모델은 MODEL_DIR/current(6장 에이전트가 고른 버전)의 model.onnx 와 card.json(임계값)이다
지표(127.0.0.1:9104)
  edge_retrain_events_total{result}   result=published|rejected_fault|insufficient_rows|no_gain
개선이 MIN_GAIN(오경보율 차) 보다 작으면 Δ 를 올리지 않는다(no_gain). 다른 사이트의 Δ 로 이미 새 모델을 받은 경우다
  edge_retrain_train_seconds          학습(맞추기) 시간
  edge_retrain_delta_bytes            마지막 Δ 본문 바이트
"""
import json
import os
import threading
import time
from collections import deque
from pathlib import Path

import numpy as np
import onnx
from onnx import numpy_helper
import paho.mqtt.client as mqtt
from prometheus_client import Counter, Gauge, Histogram, start_http_server

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
RAW_TOPICS = [t for t in os.environ.get("RAW_TOPICS", "sensors/#,local/sensors/#").split(",") if t]
LABEL_TOPIC = os.environ.get("LABEL_TOPIC", "local/labels/#")
EVENT_TOPIC = os.environ.get("EVENT_TOPIC", "local/events/drift")
DETECTOR = os.environ.get("DETECTOR", "adwin")
SEG = int(os.environ.get("LABEL_SEG", "200"))
CONFIRM_SEGS = int(os.environ.get("CONFIRM_SEGS", "6"))   # 6구간 = 1,200건 = 합성 신호 한 주기
RETAIN_S = float(os.environ.get("RETAIN_S", "300"))
COMPONENTS = int(os.environ.get("COMPONENTS", "3"))
MODEL_DIR = Path(os.environ.get("MODEL_DIR", "/var/lib/cl-al-ops/models"))
PORT = int(os.environ.get("METRICS_PORT", "9104"))
NODE = os.environ.get("NODE_NAME", "edge")
MIN_GAIN = float(os.environ.get("MIN_GAIN", "0.1"))

EVENTS = Counter("edge_retrain_events", "재학습 판정", ["result"])
TRAIN_S = Histogram("edge_retrain_train_seconds", "학습 시간", buckets=(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1))
DELTA_B = Gauge("edge_retrain_delta_bytes", "마지막 Δ 본문 바이트")

lock = threading.Lock()
buf: dict[tuple[str, str], deque] = {}      # (sensor, run) → deque[(seq, 단조 시각, 값)]
pending: dict[tuple[str, str], dict] = {}   # 감지 뒤 라벨을 기다리는 실행
done: set = set()


def load_base() -> dict:
    cur = MODEL_DIR / "current"
    m = onnx.load(str(cur / "model.onnx"))
    init = {t.name: numpy_helper.to_array(t) for t in m.graph.initializer}
    card = json.loads((cur / "card.json").read_text())
    return {"digest": os.readlink(cur), "mu": init["mu"].astype(np.float64), "W": init["W"].astype(np.float64),
            "threshold": float(card["threshold"]), "version": card.get("version")}


def score(x: np.ndarray, mu: np.ndarray, w: np.ndarray) -> np.ndarray:
    xc = x - mu
    err = xc - xc @ w @ w.T
    return (err ** 2).mean(1)


def fit(x: np.ndarray, w_old: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    mu = x.mean(0)
    _, _, vt = np.linalg.svd(x - mu, full_matrices=False)
    w = vt[:COMPONENTS].T
    u, _, v = np.linalg.svd(w.T @ w_old)    # 직교 프로크루스테스: w R ≈ w_old
    return mu, w @ (u @ v)


def try_train(client: mqtt.Client, key: tuple[str, str]) -> None:
    p = pending[key]
    segs = p["segments"]
    if any(segs.get(s0) is None for s0 in p["need"]):
        return
    del pending[key]
    done.add(key)
    t_confirm = time.time_ns()
    faults = [s0 for s0 in p["need"] if segs[s0]["label"] != "normal"]
    if faults:
        EVENTS.labels("rejected_fault").inc()
        print("REJECT " + json.dumps({"t_ns": t_confirm, "node": NODE, "sensor": key[0], "run": key[1],
                                      "detect_seq": p["seq"], "fault_segments": faults}), flush=True)
        return
    lo, hi = p["need"][0], p["need"][-1] + SEG - 1
    with lock:
        rows = sorted((seq, v) for seq, _, v in buf.get(key, ()) if lo <= seq <= hi)
    if len(rows) != hi - lo + 1:
        EVENTS.labels("insufficient_rows").inc()
        print("SKIP " + json.dumps({"t_ns": t_confirm, "sensor": key[0], "run": key[1], "rows": len(rows),
                                    "need": hi - lo + 1}), flush=True)
        return
    x = np.asarray([v for _, v in rows], dtype=np.float64)
    base = load_base()
    t0 = time.perf_counter()
    mu, w = fit(x, base["W"])
    train_s = time.perf_counter() - t0
    TRAIN_S.observe(train_s)
    s_old, s_new = score(x, base["mu"], base["W"]), score(x, mu, w)
    thr = base["threshold"]
    body = {"site": NODE, "sensor": key[0], "run": key[1], "base_digest": base["digest"], "base_version": base["version"],
            "detector": DETECTOR, "detect_seq": p["seq"], "detect_t_ns": p["t_ns"], "confirm_t_ns": t_confirm,
            "segments": p["need"], "labels_used": len(p["need"]), "rows": len(x),
            "delta": {"mu": np.round(mu - base["mu"], 6).tolist(), "W": np.round(w - base["W"], 6).tolist()},
            "eval": {"threshold": thr,
                     "before": {"mean_score": round(float(s_old.mean()), 6), "alarm_ratio": round(float((s_old > thr).mean()), 4)},
                     "after": {"mean_score": round(float(s_new.mean()), 6), "alarm_ratio": round(float((s_new > thr).mean()), 4)}},
            "train_ms": round(train_s * 1e3, 3), "t_ns": time.time_ns()}
    payload = json.dumps(body, separators=(",", ":"))
    gain = body["eval"]["before"]["alarm_ratio"] - body["eval"]["after"]["alarm_ratio"]
    if gain < MIN_GAIN:
        EVENTS.labels("no_gain").inc()
        print("NOGAIN " + json.dumps({**{k: v for k, v in body.items() if k != "delta"}, "gain": round(gain, 4)}), flush=True)
        return
    client.publish(f"updates/{key[0]}", payload, qos=1)
    EVENTS.labels("published").inc()
    DELTA_B.set(len(payload))
    print("DELTA " + json.dumps({**{k: v for k, v in body.items() if k != "delta"}, "bytes": len(payload)}), flush=True)


def main() -> None:
    start_http_server(PORT, addr="127.0.0.1")

    def on_message(client, userdata, msg) -> None:
        b = json.loads(msg.payload)
        key = (b["sensor"], b["run"])
        if msg.topic == EVENT_TOPIC:
            if b.get("detector") != DETECTOR or key in done or key in pending:
                return
            first = (b["seq"] // SEG + 1) * SEG    # 감지 뒤 첫 구간 경계
            pending[key] = {"seq": b["seq"], "t_ns": b["t_ns"], "segments": {},
                            "need": [first + i * SEG for i in range(CONFIRM_SEGS)]}
            print("WAIT " + json.dumps({"t_ns": time.time_ns(), "sensor": key[0], "run": key[1], "detect_seq": b["seq"],
                                        "need": pending[key]["need"]}), flush=True)
            # 감지보다 라벨이 먼저 와 있을 수 있다
            for s0, lab in list(userdata["early"].get(key, {}).items()):
                if s0 in pending[key]["need"]:
                    pending[key]["segments"][s0] = lab
            try_train(client, key)
        elif msg.topic.startswith("local/labels/"):
            if b["kind"] != "qc":
                return
            userdata["early"].setdefault(key, {})[b["seq_start"]] = b
            if key in pending and b["seq_start"] in pending[key]["need"]:
                pending[key]["segments"][b["seq_start"]] = b
                try_train(client, key)
        else:
            now = time.monotonic()
            with lock:
                q = buf.setdefault(key, deque())
                q.append((b["seq"], now, b["values"]))
                while q and now - q[0][1] > RETAIN_S:
                    q.popleft()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge-retrain-{NODE}", protocol=mqtt.MQTTv311,
                         userdata={"early": {}})
    client.max_inflight_messages_set(200)
    client.on_message = on_message
    client.on_connect = lambda c, u, f, rc, p: [c.subscribe(t, qos=1) for t in RAW_TOPICS + [LABEL_TOPIC, EVENT_TOPIC]]
    client.connect(HOST, 1883, keepalive=30)
    print("START " + json.dumps({"detector": DETECTOR, "confirm_segs": CONFIRM_SEGS, "retain_s": RETAIN_S}), flush=True)
    client.loop_forever()


if __name__ == "__main__":
    main()
