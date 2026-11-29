"""검수 봇(12장) — 사람 검수자를 흉내 낸다. Label Studio 의 미검수 작업을 하나씩 집어 정해진 시간 뒤 답을 단다.

답은 작업에 실린 후보 헤더의 gt(참 클래스)다. 사람이 늘 맞힌다고 둔 오라클이다(ERROR_RATE 로 틀리게 할 수 있다)
SECONDS_PER_TASK: 한 건에 쓰는 시간(가정값. 이 장의 비용 표는 이 값과 건수를 곱한 것이다)
로그: ANNOTATE 한 줄씩
"""
import json
import os
import random
import time

import lsapi

SECONDS = float(os.environ.get("SECONDS_PER_TASK", "5"))
ERROR_RATE = float(os.environ.get("ERROR_RATE", "0"))
POLL_S = float(os.environ.get("POLL_S", "2"))


def main() -> None:
    pid = lsapi.project_id()
    rng = random.Random(0)
    print("START " + json.dumps({"project": pid, "seconds_per_task": SECONDS, "error_rate": ERROR_RATE}), flush=True)
    while True:
        tasks, page = [], 1
        while True:
            res = lsapi.call("GET", f"/api/tasks/?project={pid}&page={page}&page_size=200&fields=all")
            got = res.get("tasks", [])
            tasks += [t for t in got if not t.get("annotations")]
            if len(got) < 200:
                break
            page += 1
        if not tasks:
            time.sleep(POLL_S)
            continue
        for t in sorted(tasks, key=lambda t: t["id"]):
            t0 = time.time()
            time.sleep(SECONDS)
            gt = t["data"]["candidate"]["gt"]
            label = gt if rng.random() >= ERROR_RATE else rng.choice([i for i in range(10) if i != gt])
            lsapi.call("POST", f"/api/tasks/{t['id']}/annotations/", {
                "result": [{"from_name": "label", "to_name": "image", "type": "choices",
                            "value": {"choices": [lsapi.CLASSES[label]]}}],
                "lead_time": round(time.time() - t0, 3)})
            print("ANNOTATE " + json.dumps({"task": t["id"], "label": label, "gt": gt, "t_ns": time.time_ns(),
                                            "seq": t["data"]["candidate"]["seq"], "run": t["data"]["candidate"].get("run")}),
                  flush=True)


if __name__ == "__main__":
    main()
