"""엣지 라벨 조인(labeler) — 늦게 오는 라벨을 엣지에 보관한 원시 구간과 묶어 라벨 붙은 표본만 중앙으로 올린다.

원시 센서 값(sensors/#, local/sensors/#)을 센서·실행별로 RETAIN_MAX_S 초 동안 링 버퍼에 둔다
라벨(local/labels/#)이 오면 seq_start~seq_end 의 행을 찾는다
  - 실제 올리기 판정은 RETAIN_S(보관 기간)로 한다. 가장 오래된 행이 RETAIN_S 보다 오래됐거나 빠진 행이 있으면 만료
  - 보관 기간별 성공률 곡선을 한 번에 얻으려고 RETAIN_GRID 의 기간마다 "그 기간이었다면 묶였는가"를 함께 센다
  - fault 라벨은 다 올리고, normal 라벨은 NORMAL_KEEP 비율만 올린다(구간 시작 seq 의 해시로 고른다)
올리는 토픽 labeled/<센서>(브리지가 edge/<site>/labeled/<센서> 로 넘긴다)
  본문: 라벨 본문 + {"rows": [[...], ...], "arrive_ts_ns", "upload_ts_ns", "retain_s"}
지표(127.0.0.1:9103)
  edge_labeler_labels_total{kind,label}
  edge_labeler_join_total{kind,retain,result}      result=joined|expired
  edge_labeler_uploads_total{kind,label}, edge_labeler_upload_bytes_total
  edge_labeler_label_delay_seconds{kind}            구간 끝 → 엣지 도착
"""
import hashlib
import json
import os
import threading
import time
from collections import deque

import paho.mqtt.client as mqtt
from prometheus_client import Counter, Histogram, start_http_server

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
RAW_TOPICS = [t for t in os.environ.get("RAW_TOPICS", "sensors/#,local/sensors/#").split(",") if t]
LABEL_TOPIC = os.environ.get("LABEL_TOPIC", "local/labels/#")
RETAIN_S = float(os.environ.get("RETAIN_S", "120"))
RETAIN_GRID = [float(x) for x in os.environ.get("RETAIN_GRID", "30,60,120,300,600").split(",")]
RETAIN_MAX_S = max(RETAIN_GRID + [RETAIN_S])
NORMAL_KEEP = float(os.environ.get("NORMAL_KEEP", "0.1"))
PORT = int(os.environ.get("METRICS_PORT", "9103"))
NODE = os.environ.get("NODE_NAME", "edge")

LABELS = Counter("edge_labeler_labels", "받은 라벨", ["kind", "label"])
JOIN = Counter("edge_labeler_join", "보관 기간별 조인 결과", ["kind", "retain", "result"])
UPLOADS = Counter("edge_labeler_uploads", "올린 라벨 표본", ["kind", "label"])
UP_BYTES = Counter("edge_labeler_upload_bytes", "올린 본문 바이트")
DELAY = Histogram("edge_labeler_label_delay_seconds", "구간 끝 → 엣지 도착", ["kind"],
                  buckets=(5, 10, 20, 30, 60, 90, 120, 180, 300, 600))

lock = threading.Lock()
buf: dict[tuple[str, str], deque] = {}   # (sensor, run) → deque[(seq, 도착 단조 시각, 값)]


def keep_normal(run: str, s0: int) -> bool:
    h = int(hashlib.sha256(f"{run}:{s0}".encode()).hexdigest()[:8], 16)
    return h / 0xFFFFFFFF < NORMAL_KEEP


def on_raw(b: dict) -> None:
    now = time.monotonic()
    with lock:
        q = buf.setdefault((b["sensor"], b["run"]), deque())
        q.append((b["seq"], now, b["values"]))
        while q and now - q[0][1] > RETAIN_MAX_S:
            q.popleft()


def on_label(client: mqtt.Client, b: dict) -> None:
    arrive_ns, now = time.time_ns(), time.monotonic()
    kind, s0, s1 = b["kind"], b["seq_start"], b["seq_end"]
    LABELS.labels(kind, b["label"]).inc()
    delay = (arrive_ns - b["event_end_ts_ns"]) / 1e9
    DELAY.labels(kind).observe(delay)
    with lock:
        rows = [(seq, t, v) for seq, t, v in buf.get((b["sensor"], b["run"]), ()) if s0 <= seq <= s1]
    complete = len(rows) == s1 - s0 + 1
    oldest_age = now - min(t for _, t, _ in rows) if rows else None
    joined = {}
    for r in RETAIN_GRID:
        ok = complete and oldest_age is not None and oldest_age <= r
        joined[r] = ok
        JOIN.labels(kind, f"{r:g}", "joined" if ok else "expired").inc()
    ok = complete and oldest_age is not None and oldest_age <= RETAIN_S
    want = b["label"] == "fault" or keep_normal(b["run"], s0)
    nbytes = 0
    if ok and want:
        out = {**b, "rows": [v for _, _, v in sorted(rows)], "arrive_ts_ns": arrive_ns,
               "upload_ts_ns": time.time_ns(), "retain_s": RETAIN_S}
        payload = json.dumps(out, separators=(",", ":"))
        client.publish(f"labeled/{b['sensor']}", payload, qos=1)
        nbytes = len(payload)
        UPLOADS.labels(kind, b["label"]).inc()
        UP_BYTES.inc(nbytes)
    print("LABEL " + json.dumps({"t_ns": arrive_ns, "node": NODE, "run": b["run"], "kind": kind, "label": b["label"],
                                 "seq_start": s0, "seq_end": s1, "delay_s": round(delay, 3), "rows": len(rows),
                                 "complete": complete, "oldest_age_s": round(oldest_age, 2) if oldest_age else None,
                                 "joined": {f"{k:g}": v for k, v in joined.items()},
                                 "uploaded": bool(nbytes), "bytes": nbytes, "wanted": want}), flush=True)


def main() -> None:
    start_http_server(PORT, addr="127.0.0.1")

    def on_message(client, userdata, msg) -> None:
        b = json.loads(msg.payload)
        if msg.topic.startswith("local/labels/"):
            on_label(client, b)
        else:
            on_raw(b)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge-labeler-{NODE}", protocol=mqtt.MQTTv311)
    client.max_inflight_messages_set(200)
    client.on_message = on_message
    client.on_connect = lambda c, u, f, rc, p: [c.subscribe(t, qos=1) for t in RAW_TOPICS + [LABEL_TOPIC]]
    client.connect(HOST, 1883, keepalive=30)
    print("START " + json.dumps({"retain_s": RETAIN_S, "grid": RETAIN_GRID, "normal_keep": NORMAL_KEEP}), flush=True)
    client.loop_forever()


if __name__ == "__main__":
    main()
