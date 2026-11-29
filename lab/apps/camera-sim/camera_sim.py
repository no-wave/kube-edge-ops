"""엣지 카메라 시뮬레이터(11장) — EuroSAT 스트림 영상을 정해진 순서로 내보내고 시간에 따라 손상을 키운다.

영상: 이미지에 넣은 /data/stream-<site>.npz(x uint8 [N,64,64,3], y). 시드로 섞은 순서의 START 번째부터 FRAMES 장을 낸다
손상 일정 SCHEDULE: "시작프레임:종류:강도,..." 예) "0:none:0,1200:noise:1,2400:noise:3,3600:noise:5"
  종류는 corrupt.py 의 noise·blur·brightness. 손상 난수는 (SEED, seq) 로 정해 같은 실행이면 같은 영상이 나온다
토픽 TOPIC(기본 local/camera/<CAM>). 브리지가 넘기지 않는 엣지 전용 토픽이다
본문: 헤더 JSON 한 줄 + b"\\n" + 원시 픽셀 12,288바이트(64×64×3)
  헤더 {run, cam, seq, idx, kind, severity, gt, t_ns}
  gt(참 클래스)는 측정용이다. 선별기는 선별에 쓰지 않고 업로드 헤더에 실어 12장 자동 라벨 정확도를 잴 때만 쓴다
로그: START·PHASE·DONE 한 줄씩
"""
import json
import os
import time

import numpy as np
import paho.mqtt.client as mqtt

from corrupt import corrupt

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
SITE = os.environ.get("SITE", "site-a")
CAM = os.environ.get("CAM", "cam0")
RUN = os.environ.get("RUN", "run")
SEED = int(os.environ.get("SEED", "0"))
FPS = float(os.environ.get("FPS", "10"))
FRAMES = int(os.environ.get("FRAMES", "4800"))
START = int(os.environ.get("START", "0"))   # 13장: 순열의 START 번째부터 낸다(단계마다 다른 영상. START+FRAMES ≤ 4,800 을 지킨다)
TOPIC = os.environ.get("TOPIC", f"local/camera/{CAM}")
SCHEDULE = [(int(a), b, int(c)) for a, b, c in (p.split(":") for p in os.environ.get(
    "SCHEDULE", "0:none:0,1200:noise:1,2400:noise:3,3600:noise:5").split(","))]
DATA = os.environ.get("DATA", f"/data/stream-{SITE}.npz")


def phase(seq: int) -> tuple[str, int]:
    kind, sev = "none", 0
    for start, k, s in SCHEDULE:
        if seq >= start:
            kind, sev = k, s
    return kind, sev


def main() -> None:
    z = np.load(DATA)
    x, y = z["x"], z["y"]
    order = np.random.default_rng(SEED).permutation(len(x))
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"camera-{SITE}-{RUN}", protocol=mqtt.MQTTv311)
    client.max_inflight_messages_set(200)
    client.connect(HOST, 1883, keepalive=30)
    client.loop_start()
    print("START " + json.dumps({"run": RUN, "site": SITE, "frames": FRAMES, "start": START, "fps": FPS, "schedule": SCHEDULE,
                                 "t_ns": time.time_ns()}), flush=True)
    t0 = time.monotonic()
    last = None
    for seq in range(FRAMES):
        idx = int(order[(START + seq) % len(order)])
        kind, sev = phase(seq)
        if (kind, sev) != last:
            print("PHASE " + json.dumps({"seq": seq, "kind": kind, "severity": sev, "t_ns": time.time_ns()}), flush=True)
            last = (kind, sev)
        img = x[idx]
        if kind != "none" and sev > 0:
            img = corrupt(img[None], kind, sev, np.random.default_rng([SEED, seq]))[0]
        head = {"run": RUN, "cam": CAM, "seq": seq, "idx": idx, "kind": kind, "severity": sev, "gt": int(y[idx]),
                "t_ns": time.time_ns()}
        client.publish(TOPIC, json.dumps(head, separators=(",", ":")).encode() + b"\n" + img.astype(np.uint8).tobytes(), qos=1)
        delay = t0 + (seq + 1) / FPS - time.monotonic()
        if delay > 0:
            time.sleep(delay)
    time.sleep(2)
    print("DONE " + json.dumps({"run": RUN, "frames": FRAMES, "seconds": round(time.monotonic() - t0, 2),
                                "t_ns": time.time_ns()}), flush=True)
    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
