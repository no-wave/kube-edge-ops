"""중앙 백프레셔 제어(11장) — 라벨 큐(Kafka vision-candidates)가 밀린 정도를 보고 엣지 업로드 계수를 내려보낸다.

lag = 토픽 끝 오프셋 − 라벨링 소비 그룹(GROUP)의 커밋 오프셋(파티션 합)
factor = 1 (lag ≤ LOW), 0 (lag ≥ HIGH), 그 사이는 직선
PERIOD 초마다 중앙 MQTT edge/<site>/control/backpressure 에 {"factor","lag","t_ns"} 를 retain 으로 낸다
엣지 브리지의 subscription 이 받아 엣지 로컬 control/backpressure 로 다시 낸다
로그: BP {...} (계수가 바뀔 때와 10초마다)
"""
import json
import os
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Consumer, TopicPartition

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "vision-candidates")
GROUP = os.environ.get("GROUP", "labeling")
MQTT_HOST = os.environ.get("MQTT_HOST", "mqtt.data.svc")
SITES = os.environ.get("SITES", "site-a,site-b").split(",")
LOW = float(os.environ.get("LOW", "50"))
HIGH = float(os.environ.get("HIGH", "200"))
PERIOD = float(os.environ.get("PERIOD", "2"))


def factor_of(lag: int) -> float:
    if lag <= LOW:
        return 1.0
    if lag >= HIGH:
        return 0.0
    return round(1.0 - (lag - LOW) / (HIGH - LOW), 3)


def main() -> None:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": GROUP, "enable.auto.commit": False})
    parts = [TopicPartition(TOPIC, p) for p in c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions]
    m = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="backpressure-0", protocol=mqtt.MQTTv311)
    m.connect(MQTT_HOST, 1883, keepalive=30)
    m.loop_start()
    last_f, last_log = None, 0.0
    print("START " + json.dumps({"topic": TOPIC, "group": GROUP, "low": LOW, "high": HIGH, "sites": SITES}), flush=True)
    while True:
        lag = 0
        for tp in c.committed(parts, timeout=10):
            lo, hi = c.get_watermark_offsets(tp, timeout=10)
            lag += hi - (tp.offset if tp.offset >= 0 else lo)
        f = factor_of(lag)
        body = {"factor": f, "lag": lag, "t_ns": time.time_ns()}
        for s in SITES:
            m.publish(f"edge/{s}/control/backpressure", json.dumps(body), qos=1, retain=True)
        if f != last_f or time.monotonic() - last_log > 10:
            print("BP " + json.dumps(body), flush=True)
            last_f, last_log = f, time.monotonic()
        time.sleep(PERIOD)


if __name__ == "__main__":
    main()
