"""엣지 shadow 평가기(14장) — 같은 노드에서 운영 모델(live)과 후보 모델(shadow)에 같은 카메라 영상을 넣고 비교한다.

  live   127.0.0.1:8000 (edge-vision 의 Triton, 운영 중)
  shadow 127.0.0.1:8010 (edge-vision-shadow 의 Triton, 후보. 출력은 어디에도 쓰지 않는다)
영상(local/camera/#)을 묶음으로 두 Triton 에 보내고, 창(WINDOW 장)마다 SHADOW 한 줄을 찍는다
  영상이 IDLE_S 초 동안 없으면(카메라 실행이 끝나면) 덜 찬 창도 내보낸다
  n, 일치율(agree), 두 모델 정확도(gt 는 카메라 시뮬레이터가 실은 측정용 값이다), 추론 지연 p50·p99, 오류 수, 후보 다이제스트
현장에는 gt 가 없다. 그때 판정은 일치율·지연·오류만 쓰고 정확도는 중앙 라벨(12장)이 붙은 업로드분으로 잰다
지표(127.0.0.1:9106) edge_shadow_*
"""
import json
import os
import queue
import threading
import time
import urllib.request

import numpy as np
import paho.mqtt.client as mqtt
from prometheus_client import Counter, Gauge, start_http_server

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
NODE = os.environ.get("NODE_NAME", "edge")
TOPIC = os.environ.get("CAMERA_TOPIC", "local/camera/#")
LIVE = os.environ.get("LIVE_URL", "http://127.0.0.1:8000")
SHADOW = os.environ.get("SHADOW_URL", "http://127.0.0.1:8010")
MODEL = os.environ.get("MODEL", "student")
LINK = os.environ.get("SHADOW_LINK", "/var/lib/cl-al-ops/vision-shadow/repo/student/1")
BATCH = int(os.environ.get("BATCH", "16"))
BATCH_WAIT = float(os.environ.get("BATCH_WAIT_MS", "100")) / 1e3
WINDOW = int(os.environ.get("WINDOW", "200"))
PORT = int(os.environ.get("METRICS_PORT", "9106"))
IDLE_S = float(os.environ.get("IDLE_S", "3"))

FRAMES = Counter("edge_shadow_frames", "비교한 영상")
CORRECT = Counter("edge_shadow_correct", "맞힌 영상(측정용 gt)", ["model"])
AGREE = Counter("edge_shadow_agree", "두 모델 예측이 같은 영상")
ERRORS = Counter("edge_shadow_errors", "추론 실패", ["model"])
INFO = Gauge("edge_shadow_model_info", "후보 모델 다이제스트", ["digest"])

q: "queue.Queue[tuple[dict, bytes]]" = queue.Queue(maxsize=1000)


def infer(url: str, x: np.ndarray) -> np.ndarray:
    head = json.dumps({"inputs": [{"name": "image", "shape": list(x.shape), "datatype": "FP32",
                                   "parameters": {"binary_data_size": x.nbytes}}],
                       "outputs": [{"name": "logits", "parameters": {"binary_data": True}}]}).encode()
    req = urllib.request.Request(f"{url}/v2/models/{MODEL}/infer", data=head + x.tobytes(), method="POST",
                                 headers={"Inference-Header-Content-Length": str(len(head)),
                                          "Content-Type": "application/octet-stream"})
    with urllib.request.urlopen(req, timeout=10) as r:
        hl = int(r.headers["Inference-Header-Content-Length"])
        raw = r.read()
    return np.frombuffer(raw[hl:], np.float32).reshape(len(x), -1)


def digest() -> str:
    try:
        return os.path.basename(os.path.dirname(os.path.realpath(LINK + "/model.onnx")))
    except OSError:
        return ""


def loop() -> None:
    win: list[dict] = []
    lat = {"live": [], "shadow": []}
    err = {"live": 0, "shadow": 0}
    last_dig = ""
    last_run = ""

    def flush() -> None:
        nonlocal win, lat, err
        if not win:
            return
        g = np.array([r["gt"] for r in win]); lv = np.array([r["live"] for r in win]); sh = np.array([r["shadow"] for r in win])
        pct = lambda v, p: round(float(np.percentile(v, p)), 2) if v else None
        print("SHADOW " + json.dumps({
            "node": NODE, "run": last_run, "seq": win[-1]["seq"], "n": len(win), "digest": last_dig,
            "agree": round(float((lv == sh).mean()), 4), "acc_live": round(float((lv == g).mean()), 4),
            "acc_shadow": round(float((sh == g).mean()), 4),
            "phases": sorted({f"{r['kind']}:{r['sev']}" for r in win}),
            "lat_ms": {k: {"p50": pct(v, 50), "p99": pct(v, 99)} for k, v in lat.items()}, "errors": err,
            "t_ns": time.time_ns()}, separators=(",", ":")), flush=True)
        win, lat, err = [], {"live": [], "shadow": []}, {"live": 0, "shadow": 0}

    while True:
        try:
            items = [q.get(timeout=IDLE_S)]
        except queue.Empty:
            flush()
            continue
        if items[0][0]["run"] != last_run:
            flush()
            last_run = items[0][0]["run"]
        deadline = time.monotonic() + BATCH_WAIT
        while len(items) < BATCH:
            try:
                items.append(q.get(timeout=max(0.0, deadline - time.monotonic())))
            except queue.Empty:
                break
        x = np.ascontiguousarray(np.stack([np.frombuffer(b, np.uint8).reshape(64, 64, 3) for _, b in items]), np.float32)
        pred = {}
        for name, url in (("live", LIVE), ("shadow", SHADOW)):
            t0 = time.perf_counter()
            try:
                pred[name] = infer(url, x).argmax(1)
                lat[name].append((time.perf_counter() - t0) * 1e3)
            except Exception as e:  # noqa: BLE001 - 후보가 실패해도 운영 경로는 그대로다
                err[name] += 1
                ERRORS.labels(name).inc()
                print("SHADOW_ERROR " + json.dumps({"model": name, "error": str(e)[:200], "t_ns": time.time_ns()}), flush=True)
        if len(pred) < 2:
            continue
        dig = digest()
        if dig != last_dig:
            INFO.clear(); INFO.labels(dig).set(1); last_dig = dig
        for i, (h, _) in enumerate(items):
            r = {"seq": h["seq"], "kind": h["kind"], "sev": h["severity"], "gt": h["gt"], "live": int(pred["live"][i]), "shadow": int(pred["shadow"][i])}
            win.append(r)
            FRAMES.inc()
            CORRECT.labels("live").inc(r["live"] == r["gt"])
            CORRECT.labels("shadow").inc(r["shadow"] == r["gt"])
            AGREE.inc(r["live"] == r["shadow"])
        if len(win) >= WINDOW:
            flush()


def main() -> None:
    start_http_server(PORT, addr="127.0.0.1")
    threading.Thread(target=loop, daemon=True).start()

    def on_message(client, userdata, msg) -> None:
        h, _, img = msg.payload.partition(b"\n")
        try:
            q.put_nowait((json.loads(h), img))
        except queue.Full:
            pass

    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"shadow-eval-{NODE}")
    c.on_connect = lambda cl, u, f, rc, p=None: cl.subscribe(TOPIC, qos=0)
    c.on_message = on_message
    c.connect(HOST, 1883, keepalive=30)
    print("START " + json.dumps({"node": NODE, "live": LIVE, "shadow": SHADOW, "window": WINDOW}), flush=True)
    c.loop_forever()


if __name__ == "__main__":
    main()
