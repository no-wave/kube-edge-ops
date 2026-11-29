"""라벨링 자리표시(11장) — 12장 Teacher·사람 검수가 들어오기 전, 정해진 속도로 후보를 소비하는 라벨 큐 소비자.

소비 그룹 GROUP(labeling)으로 vision-candidates 를 읽고 RATE 건/초 로 처리한 뒤 커밋한다
라벨링 처리 능력이 모자라면 lag 가 쌓이고 backpressure.py 가 엣지 업로드를 줄인다
로그: TAKE {...} (후보마다. 헤더에서 임베딩을 뺀 것 + 중앙 소비 시각)
"""
import json
import os
import time

from confluent_kafka import Consumer

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "vision-candidates")
GROUP = os.environ.get("GROUP", "labeling")
RATE = float(os.environ.get("RATE", "2"))


def main() -> None:
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": GROUP, "enable.auto.commit": False,
                  "auto.offset.reset": "earliest"})
    c.subscribe([TOPIC])
    print("START " + json.dumps({"topic": TOPIC, "group": GROUP, "rate": RATE}), flush=True)
    while True:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        t0 = time.monotonic()
        head = json.loads(msg.value().partition(b"\n")[0])
        head.pop("emb", None)
        hdr = dict(msg.headers() or [])
        print("TAKE " + json.dumps({**head, "take_t_ns": time.time_ns(), "ingest_ts_ns": int(hdr.get("ingest_ts_ns", b"0")),
                                    "offset": msg.offset(), "partition": msg.partition(), "bytes": len(msg.value())},
                                   separators=(",", ":")), flush=True)
        c.commit(msg, asynchronous=False)
        time.sleep(max(0.0, 1.0 / RATE - (time.monotonic() - t0)))


if __name__ == "__main__":
    main()
