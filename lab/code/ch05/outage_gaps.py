"""5장 단절 시험의 빠진 seq 구간 — Kafka sensor-raw 의 outage-* 실행을 전부 다시 센다.

bus_e2e.py 는 복구 20초 뒤에 센 값이다. 이 스크립트는 시간이 지난 뒤 다시 세서
늦게라도 도착한 것(캐시 재전송)과 끝내 오지 않은 것을 가른다. Mac 에서 실행한다.
결과는 lab/results/ch05/outage_gaps.json 에 쓴다.
"""
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results" / "ch05" / "outage_gaps.json"
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}

IN_POD = r'''
import json
from confluent_kafka import Consumer, TopicPartition
c = Consumer({"bootstrap.servers": "bus-kafka-bootstrap.data.svc:9092", "group.id": "ch05-gaps", "enable.auto.commit": False})
T = "sensor-raw"
parts = c.list_topics(T).topics[T].partitions
hi = {p: c.get_watermark_offsets(TopicPartition(T, p))[1] for p in parts}
c.assign([TopicPartition(T, p, 0) for p in parts])
runs, done, idle = {}, set(), 0
while len(done) < len(parts) and idle < 4:
    b = c.consume(2000, timeout=3)
    idle = 0 if b else idle + 1
    for m in b:
        if m.offset() + 1 >= hi[m.partition()]:
            done.add(m.partition())
        d = json.loads(m.value())
        if d["run"].startswith("outage-"):
            r = runs.setdefault(d["run"], {"seqs": set(), "records": 0, "first_ms": m.timestamp()[1]})
            r["seqs"].add(d["seq"]); r["records"] += 1; r["last_ms"] = m.timestamp()[1]
out = {}
for name, r in runs.items():
    s = r["seqs"]
    seg = []
    for x in sorted(set(range(max(s) + 1)) - s):
        if seg and x == seg[-1][1] + 1:
            seg[-1][1] = x
        else:
            seg.append([x, x])
    out[name] = {"unique": len(s), "records": r["records"], "max_seq": max(s), "missing": sum(b - a + 1 for a, b in seg),
                 "missing_segments": seg, "last_arrival_ms": r["last_ms"]}
print("GAPS " + json.dumps(out))
'''


def main() -> None:
    out = subprocess.run(["kubectl", "-n", "data", "exec", "-i", "deploy/ingest", "--", "python", "-"],
                         input=IN_POD, env=ENV, capture_output=True, text=True, check=True).stdout
    gaps = json.loads(next(l for l in out.splitlines() if l.startswith("GAPS "))[5:])
    result = {"counted_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "runs": dict(sorted(gaps.items()))}
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    for k, v in result["runs"].items():
        print(k, v["unique"], "missing", v["missing"], v["missing_segments"][:8])


if __name__ == "__main__":
    main()
