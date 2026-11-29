"""중앙 적재 앱 — 중앙 MQTT 의 엣지 토픽을 구독해 Kafka 로 옮긴다.

토픽 edge/<site>/sensors/<채널> 의 메시지를 본문 그대로 Kafka 토픽에 쓴다.
  - 키: 사이트 이름(사이트마다 한 파티션에 순서대로 쌓인다)
  - 헤더: mqtt_topic, ingest_ts_ns(중앙 수신 시각)
MQTT PUBACK 은 Kafka 가 쓰기를 확인한 뒤에 보낸다(manual_ack). 그래서 이 앱이 죽어도
확인하지 않은 메시지는 브로커의 영속 세션에 남아 다시 온다. 중복은 생길 수 있고 유실은 막는다(최소 한 번).
"""
import json
import os
import signal
import sys
import threading
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

MQTT_HOST = os.environ.get("MQTT_HOST", "mqtt.data.svc")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_TOPIC = os.environ.get("MQTT_TOPIC", "edge/+/sensors/#")
CLIENT_ID = os.environ.get("MQTT_CLIENT_ID", "ingest-0")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "sensor-raw")
STATS_EVERY = float(os.environ.get("STATS_EVERY", "10"))

stats = {"received": 0, "produced": 0, "failed": 0}
lock = threading.Lock()
stop = threading.Event()

producer = Producer({
    "bootstrap.servers": KAFKA,
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 5,
    "compression.type": "zstd",
})


def on_connect(client, userdata, flags, reason_code, properties):
    print(f"MQTT 연결 {reason_code} session_present={flags.session_present}", flush=True)
    client.subscribe(MQTT_TOPIC, qos=1)


def on_message(client, userdata, msg):
    site = msg.topic.split("/")[1]
    now = time.time_ns()
    with lock:
        stats["received"] += 1

    def delivered(err, _record, mid=msg.mid, qos=msg.qos):
        with lock:
            stats["failed" if err else "produced"] += 1
        if err is None:
            client.ack(mid, qos)
        else:
            print(f"Kafka 쓰기 실패: {err}", file=sys.stderr, flush=True)

    producer.produce(
        KAFKA_TOPIC, value=msg.payload, key=site.encode(),
        headers=[("mqtt_topic", msg.topic.encode()), ("ingest_ts_ns", str(now).encode())],
        on_delivery=delivered,
    )


def main() -> None:
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID,
        protocol=mqtt.MQTTv311, clean_session=False, manual_ack=True,
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.max_inflight_messages_set(1000)
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
    client.loop_start()

    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    last = time.monotonic()
    while not stop.is_set():
        producer.poll(0.1)  # 배달 확인 콜백(→ PUBACK)을 여기서 돌린다
        if time.monotonic() - last >= STATS_EVERY:
            last = time.monotonic()
            with lock:
                print("STATS " + json.dumps(stats), flush=True)
    producer.flush(10)
    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
