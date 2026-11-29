"""7장 드리프트 → 재학습 요청 실측.

엣지 sensor-sim 이 DRIFT_AT 에서 드리프트를 넣으면
  엣지 MQTT → 브리지 → 중앙 MQTT → ingest → Kafka → 드리프트 감시(Evidently) → Prometheus 규칙(for 10s)
  → Alertmanager(group_wait 5s) → Argo Events EventSource → Sensor → Argo Workflow(train-eval)
각 단계에 닿은 시각을 드리프트 주입 시각 기준 초로 잰다. 시계는 Mac 기준으로 맞춘다(엣지·서버 오프셋을 잰다).
두 사이트에서 동시에 한 쌍씩 돌린다:
  1회차 site-a 평균 이동(+0.5), site-b 분산 증가(잡음 ×3)
  2회차 site-a 센서 고정(stuck), site-b 드리프트 없음(대조군)
Mac 에서 실행한다. 터널(19090: 중앙 Prometheus)이 열려 있어야 한다
  lab/.venv/bin/python -u lab/code/ch07/trigger_e2e.py
결과: lab/results/ch07/trigger_e2e.json
"""
import json
import os
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(os.environ.get("OUT", ROOT / "results" / "ch07" / "trigger_e2e.json"))
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
PROM = "http://127.0.0.1:19090"
IMAGE = "registry.cl-al-ops.local/apps/sensor-sim:0.2.0@sha256:89b3abfb416dd41fc2deff4db6c2acb4b03d7b2dc6f02ac04d794fe512df0b29"
RATE, REF_ROWS, DRIFT_AT = 20, 2400, 3600
COUNT = int(os.environ.get("COUNT", "5400"))          # 기준 2분 + 정상 1분 + 드리프트 1분 30초
ROUNDS = [
    [("site-a", {"DRIFT_KIND": "mean", "DRIFT_MAG": 0.5}), ("site-b", {"DRIFT_KIND": "var", "DRIFT_MAG": 3})],
    [("site-a", {"DRIFT_KIND": "stuck", "DRIFT_MAG": 0}), ("site-b", None)],
]


def sh(*args: str, inp: str | None = None, check: bool = True) -> str:
    return subprocess.run(list(args), env=ENV, input=inp, capture_output=True, text=True, check=check).stdout


def kubectl(*args: str, **kw) -> str:
    return sh("kubectl", *args, **kw)


def clock_offset(cmd: list[str], n: int = 60) -> dict:
    """cmd 쪽 시계 - Mac 시계(ns). 왕복이 가장 짧은 표본을 쓴다."""
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, bufsize=1)
    best = None
    try:
        for _ in range(n):
            t0 = time.time_ns()
            p.stdin.write("x\n"); p.stdin.flush()
            remote = int(p.stdout.readline())
            t1 = time.time_ns()
            if best is None or t1 - t0 < best[1]:
                best = (remote - (t0 + t1) // 2, t1 - t0)
            time.sleep(0.02)
    finally:
        p.kill()
    return {"offset_ms": round(best[0] / 1e6, 3), "rtt_ms": round(best[1] / 1e6, 3)}


def prom(path: str, **params) -> dict:
    url = f"{PROM}{path}" + ("?" + urllib.parse.urlencode(params) if params else "")
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read())


def rfc3339_ns(s: str) -> int:
    """'2026-11-26T09:05:58.348123Z' 같은 문자열을 ns 로(소수 9자리까지)."""
    s = s.rstrip("Z")
    base, _, frac = s.partition(".")
    dt = datetime.strptime(base, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    return int(dt.timestamp()) * 10**9 + int((frac + "000000000")[:9])


def check_rule() -> str:
    """중앙 Prometheus 가 psi 규칙을 읽었는지 본다. ConfigMap 반영이 늦으면 다시 읽게 한다."""
    for _ in range(30):
        rules = prom("/api/v1/rules")["data"]["groups"]
        expr = next(r["query"] for g in rules for r in g["rules"] if r["name"] == "SensorDrift")
        if 'method="psi"' in expr:
            return expr
        urllib.request.urlopen(urllib.request.Request(f"{PROM}/-/reload", method="POST"), timeout=10)
        time.sleep(5)
    raise SystemExit("규칙이 반영되지 않았다")


def start_sim(site: str, run: str, drift: dict | None) -> str:
    env = {"SITE": site, "RUN_ID": run, "RATE": RATE, "COUNT": COUNT, "SEED": 0}
    if drift:
        env.update({"DRIFT_AT": DRIFT_AT, "DRIFT_CH": "0,1,2,3", **drift})
    name = f"sim-{run}"
    pod = {"apiVersion": "v1", "kind": "Pod",
           "metadata": {"name": name, "namespace": "edge", "labels": {"app": "sensor-sim", "run": run}},
           "spec": {"hostNetwork": True, "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/site": site},
                    "tolerations": [{"key": "node-role.kubernetes.io/edge", "operator": "Exists", "effect": "NoSchedule"}],
                    "containers": [{"name": "sim", "image": IMAGE, "imagePullPolicy": "IfNotPresent",
                                    "env": [{"name": k, "value": str(v)} for k, v in env.items()]}]}}
    kubectl("apply", "-f", "-", inp=json.dumps(pod))
    kubectl("-n", "edge", "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=180s")
    return name


def watch_alerts(stop: threading.Event, seen: dict) -> None:
    """1초마다 중앙 Prometheus 알림을 보고 (site, run) 별 activeAt 과 firing 을 처음 본 Mac 시각을 남긴다."""
    while not stop.is_set():
        try:
            for a in prom("/api/v1/alerts")["data"]["alerts"]:
                if a["labels"].get("alertname") != "SensorDrift":
                    continue
                k = (a["labels"]["site"], a["labels"]["run"])
                rec = seen.setdefault(k, {"active_at": a["activeAt"]})
                if a["state"] == "firing" and "firing_seen_mac_ns" not in rec:
                    rec["firing_seen_mac_ns"] = time.time_ns()
        except OSError:
            pass
        stop.wait(1)


def monitor_evals(since: str) -> list[dict]:
    out = kubectl("-n", "observe", "logs", "deploy/drift-monitor", f"--since-time={since}")
    return [json.loads(l[5:]) for l in out.splitlines() if l.startswith("EVAL ")]


def workflows(run: str) -> list[dict]:
    items = json.loads(kubectl("-n", "train-eval", "get", "wf", "-o", "json"))["items"]
    res = []
    for w in items:
        params = {p["name"]: p.get("value") for p in w["spec"].get("arguments", {}).get("parameters", [])}
        if params.get("run") != run:
            continue
        name = w["metadata"]["name"]
        log = kubectl("-n", "train-eval", "logs", "-l", f"workflows.argoproj.io/workflow={name}", "-c", "main", check=False)
        req = next((json.loads(l[len("RETRAIN_REQUEST "):]) for l in log.splitlines() if l.startswith("RETRAIN_REQUEST ")), None)
        res.append({"name": name, "phase": w["status"].get("phase"),
                    "created": w["metadata"]["creationTimestamp"], "started": w["status"].get("startedAt"),
                    "finished": w["status"].get("finishedAt"), "alert_starts_at": params.get("starts_at"),
                    "step_t_ns": req["t_ns"] if req else None})
    return res


def main() -> None:
    loop = "while read l; do date +%s%N; done"
    clocks = {"server": clock_offset(["ssh", "h200", f"bash -c '{loop}'"])}
    for s in ("site-a", "site-b"):
        clocks[s] = clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "bash", "-c", loop])
    off = {k: int(v["offset_ms"] * 1e6) for k, v in clocks.items()}
    print("clocks", clocks, flush=True)
    expr = check_rule()
    stamp = time.strftime("%H%M%S")
    results = []
    for i, rnd in enumerate(ROUNDS):
        since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        seen: dict = {}
        stop = threading.Event()
        th = threading.Thread(target=watch_alerts, args=(stop, seen), daemon=True)
        th.start()
        pods = {}
        for site, drift in rnd:
            run = f"t{stamp}-{i}-{site}"
            pods[run] = (site, drift, start_sim(site, run, drift))
            print("start", run, drift, flush=True)
        for run, (site, drift, name) in pods.items():
            t_end = time.time() + COUNT / RATE + 300
            while time.time() < t_end:
                if kubectl("-n", "edge", "get", "pod", name, "-o", "jsonpath={.status.phase}", check=False) in ("Succeeded", "Failed"):
                    break
                time.sleep(3)
        time.sleep(20)  # 마지막 평가·알림·워크플로가 끝날 여유
        stop.set()
        th.join()
        evals = monitor_evals(since)
        for run, (site, drift, name) in pods.items():
            log = kubectl("-n", "edge", "logs", name)
            dl = next((json.loads(l[6:]) for l in log.splitlines() if l.startswith("DRIFT ")), None)
            kubectl("-n", "edge", "delete", "pod", name, "--wait=false")
            ev = sorted([e for e in evals if e["run"] == run], key=lambda e: e["last_seq"])
            t0 = dl["ts_ns"] - off[site] if dl else None   # 드리프트 주입(Mac 시계)

            def rel(t_mac_ns):
                return round((t_mac_ns - t0) / 1e9, 2) if (t0 and t_mac_ns) else None

            per_method = {}
            for m in ("wasserstein", "psi"):
                pre = [e for e in ev if e["last_seq"] < DRIFT_AT and e["methods"][m]["share"] >= 0.5]
                post = [e for e in ev if e["last_seq"] >= DRIFT_AT]
                hit = next((e for e in post if e["methods"][m]["share"] >= 0.5), None)
                per_method[m] = {
                    "false_positive_windows": len(pre),
                    "windows_before_drift": len([e for e in ev if e["last_seq"] < DRIFT_AT]),
                    "windows_after_drift": len(post),
                    "detected_windows_after_drift": len([e for e in post if e["methods"][m]["share"] >= 0.5]),
                    "first_detect_rows_after": (hit["last_seq"] - DRIFT_AT) if hit else None,
                    "first_detect_s": rel(hit["t_ns"] - off["server"]) if hit else None,
                    "max_share_after": max((e["methods"][m]["share"] for e in post), default=None),
                    "scores_at_end": ev[-1]["methods"][m]["scores"] if ev else None,
                }
            al = seen.get((site, run))
            wfs = workflows(run)
            w0 = min(wfs, key=lambda w: w["created"]) if wfs else None
            rec = {
                "run": run, "site": site, "drift": drift, "drift_at_seq": DRIFT_AT if drift else None,
                "evals": len(ev), "eval_s_psi_max": max((e["methods"]["psi"]["eval_s"] for e in ev), default=None),
                "methods": per_method,
                "alert": None if not al else {
                    "active_s": rel(rfc3339_ns(al["active_at"]) - off["server"]),
                    "firing_seen_s": rel(al.get("firing_seen_mac_ns"))},
                "workflows": len(wfs),
                "workflow": None if not w0 else {
                    "name": w0["name"], "phase": w0["phase"],
                    "created_s": rel(rfc3339_ns(w0["created"]) - off["server"]),
                    "step_s": rel(w0["step_t_ns"] - off["server"]) if w0["step_t_ns"] else None,
                    "finished_s": rel(rfc3339_ns(w0["finished"]) - off["server"]) if w0["finished"] else None},
            }
            print("result", json.dumps(rec, ensure_ascii=False), flush=True)
            results.append(rec)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path": "엣지 sim → NanoMQ 브리지 → 중앙 MQTT → ingest → Kafka → drift-monitor(Evidently) → Prometheus(for 10s) → Alertmanager(group_wait 5s) → Argo Events → Workflow",
        "rule": expr, "rate": RATE, "count": COUNT, "ref_rows": REF_ROWS, "window": 1200, "step": 200,
        "clock_offsets_vs_mac": clocks,
        "note": "_s 는 엣지 sim 의 드리프트 주입 시각(DRIFT 줄의 ts_ns) 기준 초. created_s·finished_s 는 쿠버네티스 시각(초 단위)이라 ±1초, firing_seen_s 는 Mac 에서 1초 주기로 본 값이다",
        "runs": results}, ensure_ascii=False, indent=2) + "\n")
    print("wrote", OUT, flush=True)


if __name__ == "__main__":
    main()
