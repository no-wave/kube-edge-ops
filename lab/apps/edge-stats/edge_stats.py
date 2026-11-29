"""엣지 요약 지표 — 엣지 로컬 MQTT 의 센서 메시지를 받아 원시 값 대신 요약만 Prometheus 지표로 낸다.

127.0.0.1:9101/metrics (hostNetwork). 엣지 Prometheus Agent 가 긁어 중앙으로 remote write 한다
  edge_stats_up                                 1
  edge_stats_messages_total{sensor}
  edge_stats_last_seq{sensor}
  edge_stats_last_edge_ts_seconds{sensor}       마지막 메시지의 엣지 발행 시각(중앙 도착 지연을 재는 데 쓴다)
  edge_stats_channel_mean{sensor,channel}       최근 WINDOW 건 평균
  edge_stats_channel_std{sensor,channel}        최근 WINDOW 건 표준편차
구독은 QoS 0 이다. 브리지(QoS 1)와 따로 받으므로 업링크 전달에는 끼어들지 않는다
"""
import json
import math
import os
import time
from collections import deque

import paho.mqtt.client as mqtt
from prometheus_client import Counter, Gauge, start_http_server

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
WINDOW = int(os.environ.get("WINDOW", "1200"))
PORT = int(os.environ.get("METRICS_PORT", "9101"))

UP = Gauge("edge_stats_up", "엣지 요약 지표가 살아 있다")
MSGS = Counter("edge_stats_messages", "받은 센서 메시지", ["sensor"])
LAST = Gauge("edge_stats_last_seq", "마지막 seq", ["sensor"])
LAST_TS = Gauge("edge_stats_last_edge_ts_seconds", "마지막 메시지의 엣지 발행 시각", ["sensor"])
MEAN = Gauge("edge_stats_channel_mean", "최근 창 평균", ["sensor", "channel"])
STD = Gauge("edge_stats_channel_std", "최근 창 표준편차", ["sensor", "channel"])

windows: dict[str, deque] = {}


def on_message(client, userdata, msg) -> None:
    b = json.loads(msg.payload)
    sensor = b["sensor"]
    w = windows.setdefault(sensor, deque(maxlen=WINDOW))
    w.append(b["values"])
    MSGS.labels(sensor).inc()
    LAST.labels(sensor).set(b["seq"])
    LAST_TS.labels(sensor).set(b["ts_ns"] / 1e9)


def refresh() -> None:
    # 평균·표준편차는 1초마다 한 번 계산한다(스크레이프 주기 5초보다 짧게)
    for sensor, w in list(windows.items()):
        n = len(w)
        if n < 2:
            continue
        for c in range(len(w[0])):
            xs = [row[c] for row in w]
            m = sum(xs) / n
            MEAN.labels(sensor, str(c)).set(m)
            STD.labels(sensor, str(c)).set(math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1)))


def main() -> None:
    start_http_server(PORT, addr="127.0.0.1")
    UP.set(1)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge-stats-{os.environ.get('NODE_NAME', 'x')}",
                         protocol=mqtt.MQTTv311)
    client.on_message = on_message
    client.on_connect = lambda c, u, f, rc, p: c.subscribe("sensors/#", qos=0)
    client.connect(HOST, 1883, keepalive=30)
    client.loop_start()
    print(f"START window={WINDOW} port={PORT}", flush=True)
    while True:
        refresh()
        time.sleep(1)


if __name__ == "__main__":
    main()
