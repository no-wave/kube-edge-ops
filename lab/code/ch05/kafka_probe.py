"""5장 Kafka 검사기 — sensor-raw 를 처음부터 끝까지 읽어 실행(run)별로 도착을 센다.

중앙 적재 앱 파드 안에서 돈다(bus_e2e.py 가 kubectl exec -i 로 이 파일을 표준 입력으로 넘긴다).
인자(환경 변수 PROBE_RUNS): 셀 실행 id 를 쉼표로.
출력: 실행별 레코드 목록을 줄인 JSON 한 줄(PROBE {...}).
  레코드마다 [seq, 엣지 발행 ns, 중앙 수신 ns(ingest 헤더), Kafka 적재 ms, 본문 바이트] 를 담는다.
"""
import json
import os

from confluent_kafka import Consumer, TopicPartition

RUNS = set(os.environ["PROBE_RUNS"].split(","))
TOPIC = os.environ.get("KAFKA_TOPIC", "sensor-raw")

c = Consumer({
    "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092"),
    "group.id": "ch05-probe",
    "enable.auto.commit": False,
})
meta = c.list_topics(TOPIC, timeout=10).topics[TOPIC]
parts = []
for p in meta.partitions:
    lo, hi = c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)
    if hi > lo:
        parts.append((p, lo, hi))
c.assign([TopicPartition(TOPIC, p, lo) for p, lo, _ in parts])
remaining = {p: hi for p, _, hi in parts}

out = {r: [] for r in RUNS}
idle = 0
while remaining and idle < 6:  # 30초 동안 아무것도 안 오면 멈춘다
    batch = c.consume(1000, timeout=5)
    idle = 0 if batch else idle + 1
    for m in batch:
        if m.error():
            continue
        if m.offset() + 1 >= remaining.get(m.partition(), 0):
            remaining.pop(m.partition(), None)
        body = json.loads(m.value())
        if body.get("run") not in RUNS:
            continue
        h = dict(m.headers() or [])
        out[body["run"]].append([body["seq"], body["ts_ns"], int(h["ingest_ts_ns"]), m.timestamp()[1], len(m.value())])
c.close()
print("PROBE " + json.dumps(out, separators=(",", ":")))
