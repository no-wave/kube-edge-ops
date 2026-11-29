"""라벨 붙은 후보를 학습 데이터로 굳힌다(13장) — Kafka vision-labeled 에서 한 실행(run 접두)의 라벨을 모아 S3 npz 로 쓴다.

같은 (site, seq) 가 두 번 오면(최소 한 번 전달) 처음 것만 쓴다. 사람 라벨과 Teacher 라벨은 source 로 구분한다
결과: S3 datasets/eurosat/labeled/<prefix>.npz (x uint8 [N,64,64,3], y 라벨, gt(측정용), site, seq, kind, severity, source)
      마지막 줄 RESULT {...}
  python materialize.py --prefix c13-s1-...
"""
import argparse
import io
import json
import os
import time

import boto3
import numpy as np
from confluent_kafka import Consumer, TopicPartition

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
TOPIC = os.environ.get("TOPIC", "vision-labeled")
S3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3.data.svc:8333"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", required=True)
    a = ap.parse_args()
    t0 = time.perf_counter()
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"materialize-{time.time_ns()}", "enable.auto.commit": False})
    parts = c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    tps, ends = [], {}
    for p in parts:
        lo, hi = c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)
        ends[p] = hi
        tps.append(TopicPartition(TOPIC, p, lo))
    c.assign(tps)
    done = {p for p in parts if ends[p] == 0}
    rows, seen, scanned = [], set(), 0
    while len(done) < len(parts):
        m = c.poll(2.0)
        if m is None or m.error():
            continue
        scanned += 1
        if m.offset() + 1 >= ends[m.partition()]:
            done.add(m.partition())
        head, _, img = m.value().partition(b"\n")
        h = json.loads(head)
        if not str(h.get("run", "")).startswith(a.prefix):
            continue
        key = (h["site"], h["seq"], h["run"])
        if key in seen:
            continue
        seen.add(key)
        rows.append((h, np.frombuffer(img, np.uint8).reshape(64, 64, 3)))
    rows.sort(key=lambda r: (r[0]["run"], r[0]["seq"]))
    hs = [h for h, _ in rows]
    out = {"x": np.stack([x for _, x in rows]) if rows else np.zeros((0, 64, 64, 3), np.uint8),
           "y": np.asarray([h["label"] for h in hs], np.int64), "gt": np.asarray([h["gt"] for h in hs], np.int64),
           "site": np.asarray([h["site"] for h in hs]), "seq": np.asarray([h["seq"] for h in hs], np.int64),
           "kind": np.asarray([h["kind"] for h in hs]), "severity": np.asarray([h["severity"] for h in hs], np.int64),
           "source": np.asarray([h["source"] for h in hs])}
    buf = io.BytesIO()
    np.savez_compressed(buf, **out)
    key = f"eurosat/labeled/{a.prefix}.npz"
    S3.put_object(Bucket="datasets", Key=key, Body=buf.getvalue())
    res = {"prefix": a.prefix, "key": key, "rows": len(rows), "scanned": scanned, "bytes": buf.tell(),
           "sources": {s: int((out["source"] == s).sum()) for s in set(out["source"].tolist())},
           "label_accuracy": round(float((out["y"] == out["gt"]).mean()), 4) if rows else None,
           "seconds": round(time.perf_counter() - t0, 2)}
    print("RESULT " + json.dumps(res), flush=True)


if __name__ == "__main__":
    main()
