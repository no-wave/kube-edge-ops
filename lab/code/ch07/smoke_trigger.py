"""7장 트리거 연기 시험 — 가짜 Alertmanager 알림을 EventSource 에 보내 워크플로가 끝까지 도는지 본다.
Mac 에서 실행한다. 중앙 클러스터 안(drift-monitor 파드)에서 POST 한다
  python lab/code/ch07/smoke_trigger.py
"""
import json
import os
import subprocess
import time

ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
SITE = f"smoke-{int(time.time())}"
BODY = {"status": "firing", "groupLabels": {"alertname": "SensorDrift", "site": SITE, "run": "smoke"},
        "commonLabels": {"severity": "retrain", "site": SITE},
        "alerts": [{"status": "firing", "labels": {"site": SITE}, "startsAt": "2026-11-26T00:00:00Z"}]}


def k(*a: str) -> str:
    return subprocess.run(["kubectl", *a], env=ENV, capture_output=True, text=True, check=True).stdout


code = ("import json,sys,urllib.request;"
        "r=urllib.request.urlopen(urllib.request.Request('http://drift-eventsource-svc.control.svc:12000/alerts',"
        "data=sys.stdin.read().encode(),headers={'Content-Type':'application/json'}));print(r.status)")
t0 = time.time()
st = subprocess.run(["kubectl", "-n", "observe", "exec", "-i", "deploy/drift-monitor", "--", "python", "-c", code],
                    env=ENV, input=json.dumps(BODY), capture_output=True, text=True, check=True).stdout.strip()
while time.time() - t0 < 180:
    items = json.loads(k("-n", "train-eval", "get", "wf", "-l", f"cl-al-ops/site={SITE}", "-o", "json"))["items"]
    if items and items[0]["status"].get("phase") in ("Succeeded", "Failed", "Error"):
        w = items[0]
        log = k("-n", "train-eval", "logs", "-l", f"workflows.argoproj.io/workflow={w['metadata']['name']}", "-c", "main")
        print(json.dumps({"http": st, "workflow": w["metadata"]["name"], "phase": w["status"]["phase"],
                          "params": {p["name"]: p.get("value") for p in w["spec"]["arguments"]["parameters"] if p["name"] != "alerts"},
                          "log": log.strip()[-300:]}, ensure_ascii=False))
        break
    time.sleep(2)
else:
    raise SystemExit("워크플로가 나오지 않았다")
