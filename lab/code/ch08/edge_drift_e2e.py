"""8장 엣지 드리프트 감지(select) 실측.

엣지 sensor-sim 이 DRIFT_AT 에서 드리프트를 넣으면 같은 노드의 select 파드가 엣지 로컬 MQTT 로 받아 판정한다
  psi·ks  1,200건 창을 200건마다 평가(7장 중앙과 같은 창)
  adwin   메시지마다 6장 오토인코더 재구성 오차에 ADWIN
판정 지표 → 엣지 Prometheus Agent → remote write → 중앙 EdgeDrift 규칙 → Alertmanager → Argo Events → Workflow
두 모드를 잰다
  metrics  sim 이 local/sensors/s0 에 낸다. 브리지가 넘기지 않으므로 원시 값은 엣지 밖으로 나가지 않는다
  raw      sim 이 sensors/s0 에 낸다(5·7장과 같다). 원시 값이 중앙으로 가고, 7장 중앙 감시(SensorDrift)도 같이 돈다
업링크는 엣지 컨테이너 eth0 의 tx_bytes 증가량이다(EdgeCore·remote write·브리지 전부 포함). 실행 직전 60초의 대기 증가율도 잰다
Mac 에서 실행한다. 터널(19090)이 열려 있어야 한다
  lab/.venv/bin/python -u lab/code/ch08/edge_drift_e2e.py
결과: lab/results/ch08/edge_drift_e2e.json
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
OUT = Path(os.environ.get("OUT", ROOT / "results" / "ch08" / "edge_drift_e2e.json"))
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
PROM = "http://127.0.0.1:19090"
IMAGE = "registry.cl-al-ops.local/apps/sensor-sim:0.2.1@sha256:8964d04f7ea970f25046135b1a30a8efef2b9e0b58556fd31e67ad90e6e79621"
RATE, REF_ROWS, DRIFT_AT = 20, 2400, 3600
COUNT = int(os.environ.get("COUNT", "5400"))
IDLE_S = 60
DETECTORS = ("psi", "ks", "adwin")
MEAN = {"DRIFT_KIND": "mean", "DRIFT_MAG": 0.5}
VAR3 = {"DRIFT_KIND": "var", "DRIFT_MAG": 3}
VAR2 = {"DRIFT_KIND": "var", "DRIFT_MAG": 2}
STUCK = {"DRIFT_KIND": "stuck", "DRIFT_MAG": 0}
ROUNDS = [
    ("metrics", [("site-a", MEAN), ("site-b", VAR3)]),
    ("metrics", [("site-a", STUCK), ("site-b", None)]),
    ("metrics", [("site-a", VAR2), ("site-b", None)]),
    ("raw", [("site-a", MEAN), ("site-b", VAR3)]),
    ("raw", [("site-a", None), ("site-b", None)]),
]
ROUNDS = [ROUNDS[int(i)] for i in os.environ["ONLY"].split(",")] if os.environ.get("ONLY") else ROUNDS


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
    s = s.rstrip("Z")
    base, _, frac = s.partition(".")
    dt = datetime.strptime(base, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    return int(dt.timestamp()) * 10**9 + int((frac + "000000000")[:9])


def tx_bytes(site: str) -> int:
    return int(sh("docker", "exec", f"kubeedge-{site}", "cat", "/sys/class/net/eth0/statistics/tx_bytes"))


def select_pod(site: str) -> str:
    return kubectl("-n", "edge", "get", "pods", "-l", "app=edge-select", "--field-selector", f"spec.nodeName={site}",
                   "-o", "jsonpath={.items[0].metadata.name}")


def start_sim(site: str, run: str, drift: dict | None, topic: str) -> str:
    env = {"SITE": site, "RUN_ID": run, "RATE": RATE, "COUNT": COUNT, "SEED": 0, "TOPIC": topic}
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
    """1초마다 중앙 알림을 보고 (알림 이름, site, run) 별 activeAt 과 firing 을 처음 본 Mac 시각을 남긴다."""
    while not stop.is_set():
        try:
            for a in prom("/api/v1/alerts")["data"]["alerts"]:
                n = a["labels"].get("alertname")
                if n not in ("EdgeDrift", "SensorDrift"):
                    continue
                k = (n, a["labels"]["site"], a["labels"]["run"])
                rec = seen.setdefault(k, {"active_at": a["activeAt"]})
                if a["state"] == "firing" and "firing_seen_mac_ns" not in rec:
                    rec["firing_seen_mac_ns"] = time.time_ns()
        except OSError:
            pass
        stop.wait(1)


def select_lines(site: str, since: str) -> list[tuple[str, dict]]:
    out = kubectl("-n", "edge", "logs", select_pod(site), f"--since-time={since}")
    res = []
    for l in out.splitlines():
        for tag in ("DETECT ", "EVAL "):
            if l.startswith(tag):
                res.append((tag.strip(), json.loads(l[len(tag):])))
    return res


def workflows(run: str) -> list[dict]:
    items = json.loads(kubectl("-n", "train-eval", "get", "wf", "-o", "json"))["items"]
    res = []
    for w in items:
        params = {p["name"]: p.get("value") for p in w["spec"].get("arguments", {}).get("parameters", [])}
        if params.get("run") != run:
            continue
        res.append({"name": w["metadata"]["name"], "phase": w["status"].get("phase"),
                    "created": w["metadata"]["creationTimestamp"], "finished": w["status"].get("finishedAt")})
    return sorted(res, key=lambda w: w["created"])


def main() -> None:
    loop = "while read l; do date +%s%N; done"
    clocks = {"server": clock_offset(["ssh", "h200", f"bash -c '{loop}'"])}
    for s in ("site-a", "site-b"):
        clocks[s] = clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "bash", "-c", loop])
    off = {k: int(v["offset_ms"] * 1e6) for k, v in clocks.items()}
    print("clocks", clocks, flush=True)
    stamp = time.strftime("%H%M%S")
    results = []
    for i, (mode, rnd) in enumerate(ROUNDS):
        topic = "local/sensors/s0" if mode == "metrics" else "sensors/s0"
        # 대기 업링크(sim 없이 EdgeCore·Agent·select 만 돌 때)
        idle0 = {s: tx_bytes(s) for s, _ in rnd}
        time.sleep(IDLE_S)
        idle = {s: (tx_bytes(s) - idle0[s]) / IDLE_S for s, _ in rnd}
        since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        seen: dict = {}
        stop = threading.Event()
        th = threading.Thread(target=watch_alerts, args=(stop, seen), daemon=True)
        th.start()
        pods, tx0 = {}, {}
        for site, drift in rnd:
            run = f"e{stamp}-{i}-{site}"
            tx0[site] = (tx_bytes(site), time.time())
            pods[run] = (site, drift, start_sim(site, run, drift, topic))
            print("start", mode, run, drift, flush=True)
        tx = {}
        for run, (site, drift, name) in pods.items():
            t_end = time.time() + COUNT / RATE + 300
            while time.time() < t_end:
                if kubectl("-n", "edge", "get", "pod", name, "-o", "jsonpath={.status.phase}", check=False) in ("Succeeded", "Failed"):
                    break
                time.sleep(2)
            b0, t0w = tx0[site]
            tx[site] = {"bytes": tx_bytes(site) - b0, "seconds": round(time.time() - t0w, 1)}
        time.sleep(25)  # 마지막 판정이 remote write·규칙·알림·워크플로까지 닿을 여유
        stop.set()
        th.join()
        for run, (site, drift, name) in pods.items():
            log = kubectl("-n", "edge", "logs", name)
            dl = next((json.loads(l[6:]) for l in log.splitlines() if l.startswith("DRIFT ")), None)
            kubectl("-n", "edge", "delete", "pod", name, "--wait=false")
            lines = [(t, b) for t, b in select_lines(site, since) if b["run"] == run]
            evals = [b for t, b in lines if t == "EVAL"]
            dets = {b["detector"]: b for t, b in lines if t == "DETECT"}
            t0 = dl["ts_ns"] if dl else None   # 드리프트 주입(엣지 시계). select 도 같은 노드라 같은 시계다

            def rel_edge(t):
                return round((t - t0) / 1e9, 2) if (t0 and t) else None

            def rel_server(t):
                return round((t - off["server"] - (t0 - off[site])) / 1e9, 2) if (t0 and t) else None

            per = {}
            for d in DETECTORS:
                b = dets.get(d)
                per[d] = None if not b else {
                    "seq": b["seq"], "rows_after": (b["seq"] - DRIFT_AT) if drift else None,
                    "false_positive": (not drift) or b["seq"] < DRIFT_AT,
                    "detect_s": rel_edge(b["t_ns"])}
            v = tx[site]
            alerts = {}
            for n in ("EdgeDrift", "SensorDrift"):
                al = seen.get((n, site, run))
                alerts[n] = None if not al else {"active_s": rel_server(rfc3339_ns(al["active_at"])),
                                                 "firing_seen_s": rel_server(al["firing_seen_mac_ns"] + off["server"])
                                                 if al.get("firing_seen_mac_ns") else None}
            wfs = workflows(run)
            rec = {
                "mode": mode, "run": run, "site": site, "drift": drift, "drift_at_seq": DRIFT_AT if drift else None,
                "detectors": per,
                "evals": len(evals),
                "psi_ms_max": max((e["psi_ms"] for e in evals), default=None),
                "ks_ms_max": max((e["ks_ms"] for e in evals), default=None),
                "alerts": alerts,
                "workflows": len(wfs),
                "workflow_created_s": [rel_server(rfc3339_ns(w["created"])) for w in wfs],
                "workflow_finished_s": [rel_server(rfc3339_ns(w["finished"])) if w["finished"] else None for w in wfs],
                "uplink": {"tx_bytes": v["bytes"], "seconds": v["seconds"],
                           "bytes_per_s": round(v["bytes"] / v["seconds"], 1),
                           "idle_bytes_per_s": round(idle[site], 1),
                           "over_idle_bytes_per_s": round(v["bytes"] / v["seconds"] - idle[site], 1)},
            }
            print("result", json.dumps(rec, ensure_ascii=False), flush=True)
            results.append(rec)
        time.sleep(10)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path": "엣지 sim → 엣지 NanoMQ → select(psi·ks 창 1,200/200, ADWIN 메시지마다) → Agent remote write → 중앙 EdgeDrift → Alertmanager(group_wait 5s) → Argo Events → Workflow",
        "rate": RATE, "count": COUNT, "ref_rows": REF_ROWS, "window": 1200, "step": 200,
        "thresholds": {"psi": 0.1, "ks_alpha": 0.01, "share": 0.5, "adwin_delta": 0.002},
        "clock_offsets_vs_mac": clocks,
        "note": "detect_s 는 엣지 시계로 잰 드리프트 주입 뒤 초. active_s·firing_seen_s·workflow_*_s 는 서버 시계를 주입 시각 기준으로 옮긴 값이다(쿠버네티스 시각은 초 단위라 ±1초, firing_seen 은 1초 주기 관찰). uplink 는 엣지 컨테이너 eth0 tx_bytes 로 EdgeCore·remote write·브리지를 모두 포함한다",
        "runs": results}, ensure_ascii=False, indent=2) + "\n")
    print("wrote", OUT, flush=True)


if __name__ == "__main__":
    main()
