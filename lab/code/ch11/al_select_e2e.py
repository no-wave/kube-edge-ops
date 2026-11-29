"""11장 엣지 능동 학습 선별기 실측 — 카메라 sim → 엣지 Triton → al-select → 브리지 → Kafka → 라벨 큐.

실험(EXP=select,backpressure,offline 중 고른다. 기본 셋 다)
  select        두 사이트 동시. 손상이 시간에 따라 커진다(site-a noise, site-b blur, 강도 0→1→3→5, 1,200장씩)
                라벨링이 충분히 빠르다(label-sink RATE 5). 전략 4개의 그림자 선별을 같은 창에서 비교한다
                고른 목록(picks)을 S3 eurosat/picks/<실행>/<전략>.json 으로 올린다(라벨당 이득은 gain_eval.py)
  backpressure  두 사이트 동시. 라벨링이 느리다(RATE 0.5, 업로드 1건/초의 절반) → 150초 뒤 라벨링 멈춤(0)
                → 300초 뒤 RATE 2 로 재개. 중앙 lag·계수와 엣지 업로드 몫을 시간축으로 본다
  offline       site-a 만. 30초에 쿼터 ConfigMap 을 per_window 10 으로 바꾸고(엣지 반영 시간),
                90초에 망을 끊고 150초에 잇는다(계수 stale → OFFLINE_FACTOR, 끊긴 동안 고른 후보의 도착)
카메라 10장/초, 창 10초(100장), 기본 쿼터 창당 5장(5%)
Mac 에서 실행한다. 터널(6550·11883·15000)과 kubectl -n data port-forward svc/s3 18333:8333 이 있어야 한다
  lab/.venv/bin/python -u lab/code/ch11/al_select_e2e.py
결과: lab/results/ch11/al_select_e2e.json(실험별 키), 실행별 원 로그 요약은 같은 파일에 둔다
"""
import base64
import json
import os
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
import numpy as np

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(os.environ.get("OUT", ROOT / "results" / "ch11" / "al_select_e2e.json"))
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
IMAGE = "registry.cl-al-ops.local/apps/camera-sim:0.1.0@sha256:a771cffc60f2486d22232cc781689f54523e66ecdcb0d77a2a7abe6aaa534239"
EXPS = os.environ.get("EXP", "select,backpressure,offline").split(",")
SITES = ("site-a", "site-b")
FPS = 10
KIND = {"site-a": "noise", "site-b": "blur"}
SEED = {"site-a": 11, "site-b": 12}
STRATEGIES = ("random", "entropy", "margin", "hybrid")
QUOTA = {"window_s": 10, "per_window": 5, "strategy": "hybrid", "pool_factor": 4, "memory": 200}


def sh(*args: str, inp: str | None = None, check: bool = True) -> str:
    return subprocess.run(list(args), env=ENV, input=inp, capture_output=True, text=True, check=check).stdout


def kubectl(*args: str, **kw) -> str:
    return sh("kubectl", *args, **kw)


def clock_offset(cmd: list[str], n: int = 40) -> dict:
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


def offsets() -> dict:
    loop = "while read x; do date +%s%N; done"
    o = {s: clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "sh", "-c", loop]) for s in SITES}
    o["server"] = clock_offset(["ssh", "h200", loop])
    return o


def tagged(text: str, tag: str) -> list[dict]:
    return [json.loads(l[len(tag) + 1:]) for l in text.splitlines() if l.startswith(tag + " ")]


def pod_on(app: str, site: str) -> str:
    return kubectl("-n", "edge", "get", "pods", "-l", f"app={app}", "--field-selector", f"spec.nodeName={site}",
                   "-o", "jsonpath={.items[0].metadata.name}")


def tx_bytes(site: str) -> int:
    return int(sh("docker", "exec", f"kubeedge-{site}", "cat", "/sys/class/net/eth0/statistics/tx_bytes"))


def set_quota(q: dict) -> None:
    cm = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "al-quota", "namespace": "edge"},
          "data": {"quota.json": json.dumps(q)}}
    kubectl("apply", "-f", "-", inp=json.dumps(cm))


def set_sink(rate: float | None) -> None:
    """라벨링 자리표시의 속도. None 이면 멈춘다(replicas 0)."""
    if rate is None:
        kubectl("-n", "data", "scale", "deploy/label-sink", "--replicas=0")
        return
    kubectl("-n", "data", "set", "env", "deploy/label-sink", f"RATE={rate:g}")
    kubectl("-n", "data", "scale", "deploy/label-sink", "--replicas=1")
    kubectl("-n", "data", "rollout", "status", "deploy/label-sink", "--timeout=120s")


def start_cam(site: str, run: str, frames: int, schedule: str) -> str:
    env = {"SITE": site, "RUN": run, "SEED": SEED[site], "FPS": FPS, "FRAMES": frames, "SCHEDULE": schedule}
    name = f"cam-{run}"
    pod = {"apiVersion": "v1", "kind": "Pod",
           "metadata": {"name": name, "namespace": "edge", "labels": {"app": "camera-sim", "run": run}},
           "spec": {"hostNetwork": True, "dnsPolicy": "Default", "restartPolicy": "Never",
                    "nodeSelector": {"cl-al-ops/site": site},
                    "tolerations": [{"key": "node-role.kubernetes.io/edge", "operator": "Exists", "effect": "NoSchedule"}],
                    "containers": [{"name": "sim", "image": IMAGE, "imagePullPolicy": "IfNotPresent",
                                    "env": [{"name": k, "value": str(v)} for k, v in env.items()]}]}}
    kubectl("apply", "-f", "-", inp=json.dumps(pod))
    kubectl("-n", "edge", "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=180s")
    return name


def wait_done(pods: list[str], timeout: float) -> None:
    end = time.time() + timeout
    while time.time() < end:
        phases = [kubectl("-n", "edge", "get", "pod", p, "-o", "jsonpath={.status.phase}", check=False) for p in pods]
        if all(ph in ("Succeeded", "Failed") for ph in phases):
            return
        time.sleep(5)
    raise TimeoutError(pods)


def logs(ns: str, target: str, container: str | None, since: str) -> str:
    args = ["-n", ns, "logs", target, f"--since-time={since}"]
    if container:
        args += ["-c", container]
    return kubectl(*args, check=False)


def pct(a, q) -> float | None:
    return round(float(np.percentile(a, q)), 2) if len(a) else None


def analyze_site(frames: list[dict], selects: list[dict], takes: list[dict], cam: list[dict], off: dict, site: str) -> dict:
    """한 사이트·한 실행의 FRAME·SELECT·TAKE 로그를 정리한다."""
    by_seq = {f["seq"]: f for f in frames}
    err = np.array([f["pred"] != f["gt"] for f in frames])
    corrupted = np.array([f["sev"] > 0 for f in frames])
    phases = {}
    for f in frames:
        k = f"{f['kind']}:{f['sev']}"
        p = phases.setdefault(k, {"frames": 0, "errors": 0, "ent": []})
        p["frames"] += 1
        p["errors"] += f["pred"] != f["gt"]
        p["ent"].append(f["ent"])
    phase_out = {k: {"frames": v["frames"], "accuracy": round(1 - v["errors"] / v["frames"], 4),
                     "mean_entropy": round(float(np.mean(v["ent"])), 4)} for k, v in phases.items()}
    strat = {}
    for s in STRATEGIES:
        seqs = [q for w in selects for q in w["picks"][s] if q in by_seq]
        fs = [by_seq[q] for q in seqs]
        per_phase = {}
        for f in fs:
            k = f"{f['kind']}:{f['sev']}"
            per_phase[k] = per_phase.get(k, 0) + 1
        strat[s] = {"picks": len(fs), "error_rate": round(float(np.mean([f["pred"] != f["gt"] for f in fs])), 4) if fs else None,
                    "corrupted_share": round(float(np.mean([f["sev"] > 0 for f in fs])), 4) if fs else None,
                    "classes": len({f["gt"] for f in fs}), "mean_entropy": round(float(np.mean([f["ent"] for f in fs])), 4) if fs else None,
                    "per_phase": per_phase}
    batches = {}
    for f in frames:   # 배치마다 같은 infer_ms 가 여러 FRAME 에 찍힌다
        batches.setdefault((f["infer_ms"], f["batch"]), 0)
    infer = np.array([k[0] for k in batches])
    bsz = np.array([k[1] for k in batches])
    lat = np.array([f["lat_ms"] for f in frames])
    up_bytes = sum(w["bytes"] for w in selects)
    uploaded = sum(len(w["picks"][w["active"]]) for w in selects)
    srv = off["server"]["offset_ms"] - off[site]["offset_ms"]   # 서버 시계 − 엣지 시계(ms)
    e2e = [((t["ingest_ts_ns"] - t["select_t_ns"]) / 1e6 - srv) for t in takes]
    take_lat = [((t["take_t_ns"] - t["select_t_ns"]) / 1e6 - srv) / 1e3 for t in takes]
    sent = cam[-1]["frames"] if cam and "frames" in cam[-1] else None
    return {"frames_sent": sent, "frames_inferred": len(frames), "base_error_rate": round(float(err.mean()), 4),
            "base_corrupted_share": round(float(corrupted.mean()), 4), "phases": phase_out, "strategies": strat,
            "windows": len(selects), "uploads": uploaded, "upload_bytes": up_bytes,
            "upload_bytes_per_s": round(up_bytes / (len(frames) / FPS), 1) if frames else None,
            "taken": len(takes), "taken_unique": len({(t["seq"]) for t in takes}),
            "select_to_kafka_ms": {"p50": pct(e2e, 50), "p99": pct(e2e, 99), "max": pct(e2e, 100)},
            "select_to_label_s": {"p50": pct(take_lat, 50), "max": pct(take_lat, 100)},
            "triton": {"batches": len(batches), "infer_ms_p50": pct(infer, 50), "infer_ms_p99": pct(infer, 99),
                       "batch_p50": pct(bsz, 50), "batch_max": int(bsz.max()) if len(bsz) else None,
                       "frame_latency_ms_p50": pct(lat, 50), "frame_latency_ms_p99": pct(lat, 99)}}


def collect(site: str, run: str, since: str, sink_since: str) -> tuple[list, list, list, list]:
    p = pod_on("edge-vision", site)
    text = logs("edge", p, "al-select", since)
    frames = [f for f in tagged(text, "FRAME") if f["run"] == run]
    selects = [w for w in tagged(text, "SELECT") if w["run"] == run]
    takes = [t for t in tagged(logs("data", "deploy/label-sink", None, sink_since), "TAKE") if t["run"] == run]
    cam = tagged(logs("edge", f"cam-{run}", None, since), "DONE")
    return frames, selects, takes, cam


def s3_client():
    get = lambda k: base64.b64decode(kubectl("-n", "data", "get", "secret", "s3-credentials", "-o",
                                             f"jsonpath={{.data.{k}}}")).decode()
    return boto3.client("s3", endpoint_url="http://127.0.0.1:18333", region_name="us-east-1",
                        aws_access_key_id=get("AWS_ACCESS_KEY_ID"), aws_secret_access_key=get("AWS_SECRET_ACCESS_KEY"))


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def exp_select() -> dict:
    rid = time.strftime("s11-%H%M%S")
    set_quota(QUOTA)
    set_sink(5)
    time.sleep(15)   # 쿼터 반영과 소비자 재시작
    off = offsets()
    since = now_iso()
    sink_since = since
    idle0 = {s: tx_bytes(s) for s in SITES}
    time.sleep(60)
    idle = {s: (tx_bytes(s) - idle0[s]) / 60 for s in SITES}
    frames_n = 4800
    pods, t0 = {}, {}
    tx0 = {}
    for s in SITES:
        sched = f"0:none:0,1200:{KIND[s]}:1,2400:{KIND[s]}:3,3600:{KIND[s]}:5"
        tx0[s] = tx_bytes(s)
        pods[s] = start_cam(s, f"{rid}-{s}", frames_n, sched)
        t0[s] = time.time()
    wait_done(list(pods.values()), frames_n / FPS + 120)
    time.sleep(20)   # 마지막 창이 닫히고 소비될 때까지
    tx = {s: (tx_bytes(s) - tx0[s]) / (time.time() - t0[s]) for s in SITES}
    res = {"run": rid, "clock": off, "quota": QUOTA, "sink_rate": 5, "frames": frames_n, "fps": FPS, "sites": {}}
    picks = {s: [] for s in STRATEGIES}
    for s in SITES:
        run = f"{rid}-{s}"
        frames, selects, takes, cam = collect(s, run, since, sink_since)
        r = analyze_site(frames, selects, takes, cam, off, s)
        r["schedule_kind"] = KIND[s]
        r["eth0_tx_Bps"] = {"idle": round(idle[s], 1), "run": round(tx[s], 1), "delta": round(tx[s] - idle[s], 1)}
        res["sites"][s] = r
        by_seq = {f["seq"]: f for f in frames}
        for st in STRATEGIES:
            for w in selects:
                for q in w["picks"][st]:
                    f = by_seq.get(q)
                    if f:
                        picks[st].append({"site": s, "idx": f["idx"], "kind": f["kind"], "severity": f["sev"],
                                          "seed": SEED[s], "seq": q})
    s3 = s3_client()
    res["picks"] = {}
    for st, items in picks.items():
        key = f"eurosat/picks/{rid}/{st}.json"
        s3.put_object(Bucket="datasets", Key=key, Body=json.dumps({"run": rid, "strategy": st, "items": items}).encode())
        res["picks"][st] = {"key": key, "n": len(items)}
    return res


def exp_backpressure() -> dict:
    rid = time.strftime("b11-%H%M%S")
    set_quota(QUOTA)
    set_sink(0.5)
    time.sleep(15)
    off = offsets()
    since = now_iso()
    frames_n = 4800
    pods = {}
    for s in SITES:
        pods[s] = start_cam(s, f"{rid}-{s}", frames_n, f"0:none:0,2400:{KIND[s]}:3")
    t_start = time.time()
    events = [{"t": 0.0, "sink": 0.5}]
    sink_text = ""   # label-sink 는 속도를 바꿀 때마다 파드가 바뀌므로 바꾸기 전에 로그를 모은다
    time.sleep(150)
    sink_text += logs("data", "deploy/label-sink", None, since)
    set_sink(None)
    events.append({"t": round(time.time() - t_start, 1), "sink": 0})
    time.sleep(150)
    set_sink(2)
    events.append({"t": round(time.time() - t_start, 1), "sink": 2})
    wait_done(list(pods.values()), frames_n / FPS + 120)
    time.sleep(60)    # 밀린 큐가 빠지는 것까지 본다
    sink_text += logs("data", "deploy/label-sink", None, since)
    bp = tagged(logs("data", "deploy/backpressure", None, since), "BP")
    t_ref = t_start * 1e9 + off["server"]["offset_ms"] * 1e6   # 서버 시계로 본 시작
    res = {"run": rid, "clock": off, "events": events, "low": 50, "high": 200,
           "bp": [{"t": round((b["t_ns"] - t_ref) / 1e9, 1), "lag": b["lag"], "factor": b["factor"]} for b in bp],
           "sites": {}}
    for s in SITES:
        run = f"{rid}-{s}"
        frames, selects, _, cam = collect(s, run, since, since)
        takes = [t for t in tagged(sink_text, "TAKE") if t["run"] == run]
        e_ref = t_start * 1e9 + off[s]["offset_ms"] * 1e6
        res["sites"][s] = {
            "windows": [{"t": round((w["t_ns"] - e_ref) / 1e9, 1), "b": w["b"], "factor": w["factor"], "lag": w["lag"],
                         "uploaded": len(w["picks"][w["active"]])} for w in selects],
            "uploads": sum(len(w["picks"][w["active"]]) for w in selects), "taken": len(takes),
            "taken_unique": len({t["seq"] for t in takes}), "frames_inferred": len(frames)}
    set_sink(5)
    return res


def exp_offline() -> dict:
    rid = time.strftime("o11-%H%M%S")
    site = "site-a"
    set_quota(QUOTA)
    set_sink(5)
    time.sleep(15)
    off = offsets()
    since = now_iso()
    frames_n = 2400
    pod = start_cam(site, f"{rid}-{site}", frames_n, f"0:none:0,600:{KIND[site]}:3")
    t_start = time.time()
    time.sleep(30)
    t_quota = time.time()
    set_quota({**QUOTA, "per_window": 10})
    time.sleep(60)
    t_cut = time.time()
    sh(str(ROOT / "infra" / "edge" / "edge-node.sh"), "cut", site)
    time.sleep(60)
    t_heal = time.time()
    sh(str(ROOT / "infra" / "edge" / "edge-node.sh"), "heal", site)
    # 노드가 다시 Ready 가 되고 로그를 읽을 수 있을 때까지
    for _ in range(60):
        if kubectl("get", "node", site, "-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}", check=False) == "True":
            break
        time.sleep(5)
    wait_done([pod], frames_n / FPS + 180)
    time.sleep(60)
    p = pod_on("edge-vision", site)
    text = logs("edge", p, "al-select", since)
    e_ref = t_start * 1e9 + off[site]["offset_ms"] * 1e6
    run = f"{rid}-{site}"
    quota_lines = [q for q in tagged(text, "QUOTA") if q["t_ns"] > t_quota * 1e9 + off[site]["offset_ms"] * 1e6]
    selects = [w for w in tagged(text, "SELECT") if w["run"] == run]
    takes = [t for t in tagged(logs("data", "deploy/label-sink", None, since), "TAKE") if t["run"] == run]
    up = [(w["window"], q) for w in selects for q in w["picks"][w["active"]]]
    got = {t["seq"] for t in takes}
    srv = off["server"]["offset_ms"] - off[site]["offset_ms"]
    cut_w = [w for w in selects if t_cut * 1e9 <= w["t_ns"] - off[site]["offset_ms"] * 1e6 <= t_heal * 1e9]
    cut_seqs = {q for w in cut_w for q in w["picks"][w["active"]]}
    late = [((t["ingest_ts_ns"] - srv * 1e6) / 1e9 - t_heal) for t in takes if t["seq"] in cut_seqs]
    set_quota(QUOTA)
    return {"run": rid, "site": site, "clock": off,
            "t": {"quota_change": round(t_quota - t_start, 1), "cut": round(t_cut - t_start, 1), "heal": round(t_heal - t_start, 1)},
            "quota_applied_s": round((quota_lines[0]["t_ns"] - off[site]["offset_ms"] * 1e6) / 1e9 - t_quota, 1) if quota_lines else None,
            "windows": [{"t": round((w["t_ns"] - e_ref) / 1e9, 1), "b": w["b"], "factor": w["factor"], "stale": w["stale"],
                         "uploaded": len(w["picks"][w["active"]])} for w in selects],
            "uploads": len(up), "taken_unique": len(got & {q for _, q in up}), "lost": len({q for _, q in up} - got),
            "taken": len(takes), "cut_window_uploads": len(cut_seqs),
            "cut_uploads_arrival_after_heal_s": {"min": pct(late, 0), "p50": pct(late, 50), "max": pct(late, 100)}}


def main() -> None:
    res = json.loads(OUT.read_text()) if OUT.exists() else {}
    res["path"] = ("카메라 sim(10장/초, local/camera/cam0) → al-select(Triton CPU 추론, 창 10초, 그림자 선별 4전략) → "
                   "candidates/cam0 → 브리지 → 중앙 MQTT → ingest-vision → Kafka vision-candidates → label-sink(labeling 그룹)")
    for e in EXPS:
        print("실험", e, flush=True)
        r = {"select": exp_select, "backpressure": exp_backpressure, "offline": exp_offline}[e]()
        res.setdefault(e, []).append(r)
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
        print(e, "완료", flush=True)


if __name__ == "__main__":
    main()
