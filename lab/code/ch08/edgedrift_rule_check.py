# 고친 EdgeDrift 규칙 확인: 짧은 평균 이동 실행에서 알림이 울리고, 실행이 끝나면 꺼지는지 본다(결과 JSON 은 쓰지 않는다)
import sys, time, json
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import edge_drift_e2e as E
run = time.strftime("rc-%H%M%S")
pod = E.start_sim("site-a", run, E.MEAN, "local/sensors/s0")
t0 = time.time(); fired = None; resolved = None
while time.time() - t0 < 900:
    a = [x for x in E.prom("/api/v1/alerts")["data"]["alerts"] if x["labels"].get("alertname") == "EdgeDrift" and x["labels"].get("run") == run]
    st = a[0]["state"] if a else None
    if st == "firing" and fired is None: fired = round(time.time() - t0, 1); print("firing", fired, flush=True)
    if fired and st is None and resolved is None: resolved = round(time.time() - t0, 1); print("resolved", resolved, flush=True); break
    time.sleep(5)
wf = E.workflows(run)
print(json.dumps({"run": run, "fired_s": fired, "resolved_s": resolved, "workflows": len(wf)}))
E.kubectl("-n", "edge", "delete", "pod", pod, "--ignore-not-found", check=False)
