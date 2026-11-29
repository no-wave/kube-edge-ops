"""엣지 능동 학습 선별기(al-select, 11장) — 카메라 영상을 엣지 Triton 으로 추론하고 라벨 줄 가치가 큰 것만 올린다.

흐름
  1. local/camera/# 영상을 받아 추론 큐에 넣는다. 큐가 차면 영상을 버리고 센다(엣지 안쪽 과부하)
  2. 추론 스레드가 BATCH 장 또는 BATCH_WAIT_MS 까지 모아 Triton(student)에 보낸다. logits·embedding 을 받는다
  3. 창(window_s)마다 그 창의 영상에서 업로드 몫 B 장을 고른다
       B = 쿼터(per_window) × 백프레셔 계수(factor)를 크레딧으로 쌓아 정수만큼 쓴다
       전략 4개를 같은 창에 모두 돌려(그림자 선별) 로그로 남기고, 활성 전략의 선택만 올린다
         random   무작위
         entropy  예측 엔트로피 상위
         margin   1·2위 확률 차 하위
         hybrid   엔트로피 상위 pool_factor×B 장 안에서 k-center 탐욕 선택(임베딩 코사인 거리).
                  최근 올린 memory 장의 임베딩을 이미 뽑힌 중심으로 본다. 창을 넘어 비슷한 영상이 다시 가지 않게 한다
  4. 선택을 candidates/<cam> 으로 낸다(브리지가 중앙 edge/<site>/candidates/<cam> 으로 넘긴다)
       본문: 헤더 JSON 한 줄 + b"\\n" + 원시 픽셀. 헤더에 점수·임베딩·전략·창 번호를 싣는다
쿼터: QUOTA_FILE(ConfigMap) {"window_s", "per_window", "strategy", "pool_factor", "memory"}. 창이 닫힐 때마다 다시 읽는다
백프레셔: 중앙이 edge/<site>/control/backpressure 에 {"factor": 0~1} 을 낸다(브리지 subscription 이 엣지로 내린다)
  STALE_S 동안 신호가 없으면 OFFLINE_FACTOR 를 쓴다. 망이 끊기면 브리지 캐시만 쌓이므로 업로드를 줄인다
지표(127.0.0.1:9105) edge_al_*  로그 FRAME(영상마다)·SELECT(창마다)·QUOTA(쿼터 변경)
"""
import json
import os
import queue
import threading
import time
import zlib
from collections import deque

import numpy as np
import paho.mqtt.client as mqtt
import tritonclient.http as th
from prometheus_client import Counter, Gauge, Histogram, start_http_server

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
NODE = os.environ.get("NODE_NAME", "edge")
CAMERA_TOPIC = os.environ.get("CAMERA_TOPIC", "local/camera/#")
CONTROL_TOPIC = os.environ.get("CONTROL_TOPIC", f"edge/{NODE}/control/backpressure")
TRITON = os.environ.get("TRITON_URL", "127.0.0.1:8000")
MODEL = os.environ.get("MODEL", "student")
QUOTA_FILE = os.environ.get("QUOTA_FILE", "/etc/al-quota/quota.json")
BATCH = int(os.environ.get("BATCH", "16"))
BATCH_WAIT = float(os.environ.get("BATCH_WAIT_MS", "100")) / 1e3
QUEUE_MAX = int(os.environ.get("QUEUE_MAX", "500"))
STALE_S = float(os.environ.get("STALE_S", "15"))
OFFLINE_FACTOR = float(os.environ.get("OFFLINE_FACTOR", "0.2"))
PORT = int(os.environ.get("METRICS_PORT", "9105"))
STRATEGIES = ("random", "entropy", "margin", "hybrid")
DEFAULT_QUOTA = {"window_s": 10, "per_window": 5, "strategy": "hybrid", "pool_factor": 4, "memory": 200}

FRAMES = Counter("edge_al_frames", "추론한 영상")
DROPPED = Counter("edge_al_frames_dropped", "추론 큐가 차서 버린 영상")
INFER = Histogram("edge_al_infer_seconds", "Triton 배치 추론 시간", buckets=(0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1))
UPLOADS = Counter("edge_al_uploads", "올린 후보", ["strategy"])
UP_BYTES = Counter("edge_al_upload_bytes", "올린 본문 바이트")
QUOTA_G = Gauge("edge_al_window_quota", "마지막 창의 업로드 몫 B")
FACTOR_G = Gauge("edge_al_backpressure_factor", "적용 중인 백프레셔 계수")
ENT_G = Gauge("edge_al_window_entropy", "마지막 창의 평균 정규화 엔트로피", ["cam"])
LOWCONF_G = Gauge("edge_al_window_lowconf_ratio", "마지막 창에서 최대 확률 0.5 미만 비율", ["cam"])
QLEN_G = Gauge("edge_al_queue_len", "추론 큐 길이")

infer_q: "queue.Queue[tuple[dict, bytes]]" = queue.Queue(maxsize=QUEUE_MAX)
lock = threading.Lock()
pool: list[dict] = []                 # 현재 창의 추론 결과
memory: deque = deque(maxlen=DEFAULT_QUOTA["memory"])   # 최근 올린 임베딩
control = {"factor": 1.0, "t": None, "lag": None}


def load_quota(prev: dict) -> dict:
    try:
        q = {**DEFAULT_QUOTA, **json.loads(open(QUOTA_FILE).read())}
    except (OSError, ValueError):
        q = prev or dict(DEFAULT_QUOTA)
    if q != prev:
        print("QUOTA " + json.dumps({"t_ns": time.time_ns(), "node": NODE, **q}), flush=True)
    return q


def softmax(z: np.ndarray) -> np.ndarray:
    e = np.exp(z - z.max(1, keepdims=True))
    return e / e.sum(1, keepdims=True)


def infer_loop() -> None:
    # tritonclient.http 는 gevent 를 쓴다. 클라이언트는 쓰는 스레드 안에서 만들어야 한다(다른 스레드에서 쓰면 greenlet.error)
    cli = th.InferenceServerClient(TRITON, connection_timeout=10, network_timeout=30)
    while True:
        items = [infer_q.get()]
        deadline = time.monotonic() + BATCH_WAIT
        while len(items) < BATCH:
            try:
                items.append(infer_q.get(timeout=max(0.0, deadline - time.monotonic())))
            except queue.Empty:
                break
        QLEN_G.set(infer_q.qsize())
        x = np.stack([np.frombuffer(img, np.uint8).reshape(64, 64, 3) for _, img in items]).astype(np.float32)
        inp = th.InferInput("image", list(x.shape), "FP32")
        inp.set_data_from_numpy(x, binary_data=True)
        t0 = time.perf_counter()
        r = cli.infer(MODEL, [inp], outputs=[th.InferRequestedOutput("logits", binary_data=True),
                                             th.InferRequestedOutput("embedding", binary_data=True)])
        dt = time.perf_counter() - t0
        INFER.observe(dt)
        p = softmax(r.as_numpy("logits").astype(np.float64))
        emb = r.as_numpy("embedding").astype(np.float64)
        emb /= np.linalg.norm(emb, axis=1, keepdims=True) + 1e-12
        ent = -(p * np.log(p + 1e-12)).sum(1) / np.log(p.shape[1])
        top2 = np.sort(p, 1)[:, -2:]
        now = time.time_ns()
        recs = []
        for i, (h, img) in enumerate(items):
            rec = {**h, "pred": int(p[i].argmax()), "pmax": float(top2[i, 1]), "entropy": float(ent[i]),
                   "margin": float(top2[i, 1] - top2[i, 0]), "emb": emb[i], "img": img, "infer_t_ns": now}
            recs.append(rec)
            # FRAME 의 gt 는 측정용이다(선별에는 쓰지 않는다)
            print("FRAME " + json.dumps({"run": h["run"], "cam": h["cam"], "seq": h["seq"], "idx": h["idx"], "kind": h["kind"],
                                         "sev": h["severity"], "gt": h["gt"], "pred": rec["pred"],
                                         "ent": round(rec["entropy"], 4), "margin": round(rec["margin"], 4),
                                         "lat_ms": round((now - h["t_ns"]) / 1e6, 1), "batch": len(items),
                                         "infer_ms": round(dt * 1e3, 2)}, separators=(",", ":")), flush=True)
        FRAMES.inc(len(items))
        with lock:
            pool.extend(recs)


def kcenter(cands: list[dict], k: int, centers: list[np.ndarray]) -> list[dict]:
    """cands 에서 k 개를 고른다. 이미 있는 중심(centers)과 뽑은 것에서 가장 먼(코사인) 후보를 차례로 고른다."""
    if k <= 0 or not cands:
        return []
    e = np.stack([c["emb"] for c in cands])
    if centers:
        d = (1 - e @ np.stack(centers).T).min(1)
    else:
        d = np.full(len(cands), np.inf)   # 중심이 없으면 첫 선택은 엔트로피 최대다
    picked: list[int] = []
    for _ in range(min(k, len(cands))):
        if not centers and not picked:
            j = int(np.argmax([c["entropy"] for c in cands]))
        else:
            dd = d.copy()
            dd[picked] = -np.inf
            j = int(np.argmax(dd))
        picked.append(j)
        d = np.minimum(d, 1 - e @ e[j])
    return [cands[j] for j in picked]


def choose(recs: list[dict], b: int, q: dict, rng: np.random.Generator) -> dict[str, list[dict]]:
    b = min(b, len(recs))
    by_ent = sorted(recs, key=lambda r: -r["entropy"])
    return {"random": [recs[i] for i in rng.choice(len(recs), b, replace=False)] if b else [],
            "entropy": by_ent[:b],
            "margin": sorted(recs, key=lambda r: r["margin"])[:b],
            "hybrid": kcenter(by_ent[:max(b, q["pool_factor"] * b)], b, list(memory))}


def window_loop(client: mqtt.Client) -> None:
    global memory
    q = load_quota({})
    credit = 0.0
    win = 0
    next_t = time.monotonic() + q["window_s"]
    while True:
        time.sleep(max(0.0, next_t - time.monotonic()))
        next_t += q["window_s"]
        with lock:
            recs = pool[:]
            pool.clear()
        q = load_quota(q)
        if memory.maxlen != q["memory"]:
            memory = deque(memory, maxlen=q["memory"])
        stale = control["t"] is None or time.monotonic() - control["t"] > STALE_S
        factor = OFFLINE_FACTOR if stale else control["factor"]
        FACTOR_G.set(factor)
        win += 1
        if not recs:
            continue
        credit = min(credit + q["per_window"] * factor, 2.0 * q["per_window"])
        b = int(credit)
        credit -= b
        QUOTA_G.set(b)
        by_cam: dict[str, list[dict]] = {}
        for r in recs:
            by_cam.setdefault(r["cam"], []).append(r)
        for cam, rs in by_cam.items():
            ENT_G.labels(cam).set(float(np.mean([r["entropy"] for r in rs])))
            LOWCONF_G.labels(cam).set(float(np.mean([r["pmax"] < 0.5 for r in rs])))
        run = recs[-1]["run"]
        rng = np.random.default_rng([zlib.crc32(run.encode()), win])
        picks = choose(recs, b, q, rng)
        active = q["strategy"] if q["strategy"] in STRATEGIES else "hybrid"
        nbytes = 0
        for r in picks[active]:
            head = {k: r[k] for k in ("run", "cam", "seq", "idx", "kind", "severity", "gt", "t_ns")}
            head.update({"site": NODE, "window": win, "strategy": active, "pred": r["pred"], "pmax": round(r["pmax"], 4),
                         "entropy": round(r["entropy"], 4), "margin": round(r["margin"], 4),
                         "emb": np.round(r["emb"], 4).tolist(), "select_t_ns": time.time_ns()})
            body = json.dumps(head, separators=(",", ":")).encode() + b"\n" + r["img"]
            client.publish(f"candidates/{r['cam']}", body, qos=1)
            nbytes += len(body)
            memory.append(r["emb"])
        UPLOADS.labels(active).inc(len(picks[active]))
        UP_BYTES.inc(nbytes)
        print("SELECT " + json.dumps({"t_ns": time.time_ns(), "node": NODE, "run": run, "window": win, "frames": len(recs),
                                      "seq_lo": min(r["seq"] for r in recs), "seq_hi": max(r["seq"] for r in recs),
                                      "b": b, "factor": factor, "stale": stale, "lag": control["lag"], "active": active,
                                      "bytes": nbytes, "picks": {s: [r["seq"] for r in v] for s, v in picks.items()}},
                                     separators=(",", ":")), flush=True)


def main() -> None:
    start_http_server(PORT, addr="127.0.0.1")
    cli = th.InferenceServerClient(TRITON, connection_timeout=10, network_timeout=30)
    while True:   # Triton 이 모델을 올릴 때까지 기다린다
        try:
            if cli.is_model_ready(MODEL):
                break
        except Exception:
            pass
        time.sleep(1)
    cli.close()

    def on_message(client, userdata, msg) -> None:
        if msg.topic == CONTROL_TOPIC:
            b = json.loads(msg.payload)
            control.update(factor=float(b["factor"]), lag=b.get("lag"), t=time.monotonic())
            return
        head, _, img = msg.payload.partition(b"\n")
        try:
            infer_q.put_nowait((json.loads(head), img))
        except queue.Full:
            DROPPED.inc()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"al-select-{NODE}", protocol=mqtt.MQTTv311)
    client.max_inflight_messages_set(200)
    client.on_message = on_message
    client.on_connect = lambda c, u, f, rc, p: [c.subscribe(t, qos=1) for t in (CAMERA_TOPIC, CONTROL_TOPIC)]
    client.connect(HOST, 1883, keepalive=30)
    client.loop_start()
    threading.Thread(target=infer_loop, daemon=True).start()
    print("START " + json.dumps({"node": NODE, "triton": TRITON, "model": MODEL, "batch": BATCH, "control": CONTROL_TOPIC}), flush=True)
    window_loop(client)


if __name__ == "__main__":
    main()
