"""5장 단절 유실 추적 — 단절 1회를 돌리며 엣지 NanoMQ 로그와 빠진 seq 의 발행 시각을 한 타임라인에 놓는다.

Mac 에서 실행한다. bus_e2e.py 의 함수를 그대로 쓴다.
  OUTAGE_S(기본 60), RATE(20), COUNT(2400), TAG(결과 파일 이름 꼬리표)
결과: lab/results/ch05/outage_trace_<TAG>.json
  - events: 단절 시점 기준 초(엣지 시계)로 맞춘 브로커 로그 줄
  - missing: 빠진 seq 구간과, 앞뒤 도착분으로 보간한 발행 시각(단절 기준 초)
"""
import json
import os
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import bus_e2e as b

OUTAGE_S = int(os.environ.get("OUTAGE_S", "60"))
RATE = int(os.environ.get("RATE", "20"))
COUNT = int(os.environ.get("COUNT", "2400"))
CUT_AFTER_S = 30
TAG = os.environ.get("TAG", "default")
OUT = b.ROOT / "results" / "ch05" / f"outage_trace_{TAG}.json"
LOG_RE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) \[\d+\] (\w+)\s+\S+?/([\w_]+\.c):\d+ (\w+): (.*)$")


def main() -> None:
    loop = "while read l; do date +%s%N; done"
    off_e = int(b.clock_offset(["docker", "exec", "-i", "kubeedge-site-a", "bash", "-c", loop])["offset_ms"] * 1e6)
    run = f"trace-{TAG}-{datetime.now().strftime('%H%M%S')}"
    name = b.start_sim("site-a", run, RATE, COUNT)
    time.sleep(CUT_AFTER_S)
    cut = time.time_ns()
    subprocess.run([str(b.EDGE_NODE), "cut", "site-a"], check=True, capture_output=True)
    time.sleep(OUTAGE_S)
    heal = time.time_ns()
    subprocess.run([str(b.EDGE_NODE), "heal", "site-a"], check=True, capture_output=True)
    sent = b.wait_done(name)
    time.sleep(30)
    recs = sorted(b.probe([run])[run])
    cut_e = cut + off_e

    # 빠진 seq 구간과 보간 발행 시각
    by_seq = {r[0]: r[1] for r in recs}
    missing, seg = [], None
    for s in range(sent):
        if s in by_seq:
            if seg:
                missing.append(seg); seg = None
            continue
        seg = seg or [s, s]
        seg[1] = s
    if seg:
        missing.append(seg)
    t0 = min(by_seq.values()) - min(by_seq) * 1e9 / RATE  # seq 0 의 발행 시각 추정
    miss_out = [{"seq": [a, z], "n": z - a + 1,
                 "published_s_from_cut": [round((t0 + a * 1e9 / RATE - cut_e) / 1e9, 2),
                                          round((t0 + z * 1e9 / RATE - cut_e) / 1e9, 2)]} for a, z in missing]

    # 브로커 로그(엣지 시계, 초 단위)
    logs = subprocess.run(["kubectl", "-n", "edge", "logs", "deploy/edge-mqtt-site-a", "--since=10m"],
                          env=b.ENV, capture_output=True, text=True).stdout
    events = []
    for line in logs.splitlines():
        m = LOG_RE.match(line)
        if not m:
            continue
        ts = datetime.strptime(m[1], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1e9
        rel = (ts - cut_e) / 1e9
        if -5 <= rel <= OUTAGE_S + 90:
            events.append({"t_s": round(rel, 1), "level": m[2], "fn": m[4], "msg": m[5][:160]})

    result = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "run": run, "rate": RATE, "sent": sent, "outage_s": OUTAGE_S, "cut_after_s": CUT_AFTER_S,
        "unique": len(by_seq), "records": len(recs), "lost": sent - len(by_seq),
        "note": "브로커 로그 시각은 초 단위로 잘려 있어 ±1초 오차가 있다",
        "missing": miss_out, "events": events,
    }
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: result[k] for k in ("run", "sent", "unique", "lost", "missing")}, ensure_ascii=False))
    for e in events:
        print(f"{e['t_s']:>7} {e['fn']}: {e['msg']}")


if __name__ == "__main__":
    main()
