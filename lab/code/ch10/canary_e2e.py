"""10장 엣지 경량 재학습 → Δ 업링크 → 중앙 병합·서명 → 노드 그룹 canary 실측.

두 사이트에서 같은 시각에 sim 을 돌린다(지표만 올리기 모드, qc 라벨, 초당 20건)
  good   seq 3600 에서 채널 0~3 평균 +0.5 영구 이동(펌웨어·교정 변경 같은 플릿 전체 변화). qc 라벨은 normal
         → select ADWIN 감지 → edge-retrain 이 qc 6구간(1,200건) 정상 확인 → 재학습 → Δ → 컨트롤러 병합·출고
         → site-a canary(오경보율 30초) → site-b 승격
  fault  고장 구간(9장)만 있다. 감지 뒤 qc 라벨에 fault 가 섞여 엣지가 재학습을 거부해야 한다
  bad    good 과 같지만 컨트롤러가 Δmu 를 -2배로 넣은 나쁜 후보를 낸다 → canary 오경보율로 site-a 만 되돌린다
실험이 끝날 때마다 두 사이트를 기준 모델(실험 전 MODEL_REF)로 되돌린다
Mac 에서 실행한다. 터널(11883·15000·19090)이 열려 있어야 한다
  lab/.venv/bin/python -u lab/code/ch10/canary_e2e.py
결과: lab/results/ch10/canary_e2e.json
"""
import json
import os
import queue
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch10"))
import release as rel  # noqa: E402

OUT = Path(os.environ.get("OUT", ROOT / "results" / "ch10" / "canary_e2e.json"))
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
IMAGE = "registry.cl-al-ops.local/apps/sensor-sim:0.4.0@sha256:d12de959d66614d79bef7f702763fde32a2f4b31111d3e556c2abc789de102fe"
RATE, DRIFT_AT = 20, 3600
COUNT = int(os.environ.get("COUNT", "9600"))    # 8분
SHIFT = {"channels": [0, 1, 2, 3], "mag": 0.5}
EXPERIMENTS = [
    {"name": "good", "seeds": (10, 11)},
    {"name": "good", "seeds": (12, 13)},
    {"name": "fault", "seeds": (1, 2)},
    {"name": "bad", "seeds": (14, 15), "corrupt": -2.0},
]
EXPERIMENTS_ALL = EXPERIMENTS
EXPERIMENTS = [EXPERIMENTS[int(i)] for i in os.environ["ONLY"].split(",")] if os.environ.get("ONLY") else EXPERIMENTS
SITES = ("site-a", "site-b")
PROM = "http://127.0.0.1:19090"


def sh(*args: str, inp: str | None = None, check: bool = True) -> str:
    return subprocess.run(list(args), env=ENV, input=inp, capture_output=True, text=True, check=check).stdout


def kubectl(*args: str, **kw) -> str:
    return sh("kubectl", *args, **kw)


def clock_offset(cmd: list[str], n: int = 60) -> dict:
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


def tagged(text: str, tag: str) -> list[dict]:
    return [json.loads(l[len(tag) + 1:]) for l in text.splitlines() if l.startswith(tag + " ")]


def pod_on(app: str, site: str) -> str:
    return kubectl("-n", "edge", "get", "pods", "-l", f"app={app}", "--field-selector", f"spec.nodeName={site}",
                   "-o", "jsonpath={.items[0].metadata.name}")


def start_sim(site: str, run: str, seed: int, kind: str) -> str:
    env = {"SITE": site, "RUN_ID": run, "RATE": RATE, "COUNT": COUNT, "SEED": seed, "TOPIC": "local/sensors/s0", "LABELS": 1}
    if kind in ("good", "bad"):
        env.update({"DRIFT_AT": DRIFT_AT, "DRIFT_KIND": "mean", "DRIFT_MAG": SHIFT["mag"],
                    "DRIFT_CH": ",".join(map(str, SHIFT["channels"]))})
    else:
        env.update({"FAULTS": 1, "FAULT_START": 2400, "FAULT_GAP": 600})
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


def alarm_series(site: str, run: str, start: float, end: float) -> list[list[float]]:
    url = f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode({
        "query": f'edge_select_alarm_ratio{{site="{site}",run="{run}"}}', "start": f"{start:.0f}", "end": f"{end:.0f}", "step": "5"})
    with urllib.request.urlopen(url, timeout=20) as r:
        res = json.loads(r.read())["data"]["result"]
    return [[float(t), float(v)] for t, v in res[0]["values"]] if res else []


def mean_between(series: list, lo: float, hi: float) -> float | None:
    v = [x for t, x in series if lo <= t <= hi]
    return round(sum(v) / len(v), 4) if v else None


def reset(base_ref: str) -> None:
    if any(rel.current_ref(s) != base_ref for s in SITES):
        rel.set_sites(list(SITES), base_ref)
    digest = base_ref.split("@")[1]
    for s in SITES:
        if rel.wait_switched(s, digest, timeout=240) is None:
            raise SystemExit(f"{s} 가 기준 모델로 돌아오지 않았다")


def main() -> None:
    loop = "while read l; do date +%s%N; done"
    clocks = {s: clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "bash", "-c", loop]) for s in SITES}
    off = {k: int(v["offset_ms"] * 1e6) for k, v in clocks.items()}
    print("clocks", clocks, flush=True)
    base_ref = rel.current_ref("site-a")
    reset(base_ref)
    stamp = time.strftime("%H%M%S")
    results = []
    q = rel.subscribe_updates()   # 구독은 한 번만 한다. 실험마다 실행 이름으로 거른다
    for i, ex in enumerate(EXPERIMENTS):
        since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        t_start = time.time()
        runs, pods = {}, {}
        for site, seed in zip(SITES, ex["seeds"]):
            runs[site] = f"c{stamp}-{EXPERIMENTS_ALL.index(ex)}-{site}"
            pods[site] = start_sim(site, runs[site], seed, ex["name"])
        print("start", ex, runs, flush=True)
        sim_end = t_start + COUNT / RATE + 30
        deltas, release, canary = [], None, None
        # Δ 를 기다린다(fault 는 오지 않아야 한다). 첫 Δ 로 출고·canary 를 돈다
        while time.time() < sim_end:
            try:
                d = q.get(timeout=2)
            except queue.Empty:
                continue
            if d["run"] not in runs.values():
                continue
            deltas.append(d)
            print("delta", d["site"], d["run"], d["_bytes"], d["eval"], flush=True)
            if release is None:
                base = rel.pull_base(d["base_digest"])
                mu, w = rel.merge(base, d, ex.get("corrupt"))
                t_merge = time.time()
                pub = rel.publish(f"e10-{stamp}-{i}", mu, w, base, d)
                t_pub = time.time()
                print("publish", pub, flush=True)
                offline = rel.offline_eval(base, mu, w, SHIFT)
                canary = rel.canary(pub, base_ref, runs)
                print("canary", json.dumps({k: v for k, v in canary.items() if k != "mac_times"}), flush=True)
                release = {"from_site": d["site"], "publish": pub, "offline_eval": offline,
                           "mac_times": {"delta_recv": d["recv_mac_ns"] / 1e9, "merged": t_merge, "published": t_pub,
                                         **canary["mac_times"]}}
        # sim 이 끝날 때까지
        for site, name in pods.items():
            for _ in range(200):
                if kubectl("-n", "edge", "get", "pod", name, "-o", "jsonpath={.status.phase}", check=False) in ("Succeeded", "Failed"):
                    break
                time.sleep(3)
        time.sleep(10)
        t_end = time.time()
        per_site, t0s = {}, {}
        for site in SITES:
            simlog = kubectl("-n", "edge", "logs", pods[site])
            dl = next(iter(tagged(simlog, "DRIFT")), None)
            faults = tagged(simlog, "FAULT")
            kubectl("-n", "edge", "delete", "pod", pods[site], "--wait=false")
            sel = kubectl("-n", "edge", "logs", pod_on("edge-select", site), f"--since-time={since}")
            det = [b for b in tagged(sel, "DETECT") if b["run"] == runs[site]]
            models = tagged(sel, "MODEL")
            rt = kubectl("-n", "edge", "logs", pod_on("edge-retrain", site), f"--since-time={since}")
            rtl = {tag: [b for b in tagged(rt, tag) if b.get("run") == runs[site]] for tag in ("WAIT", "DELTA", "REJECT", "SKIP", "NOGAIN")}
            # 기준 시각: 드리프트 주입(good·bad) 또는 첫 고장 시작(fault). 엣지 시계 → Mac 시계
            if dl:
                t0 = (dl["ts_ns"] - off[site]) / 1e9
            elif faults and simlog:
                t0 = t_start + faults[0]["start"] / RATE   # 근사: sim 시작 + seq/20
            else:
                t0 = None

            t0s[site] = t0

            def rel_s(t_mac):
                return round(t_mac - t0, 2) if (t0 and t_mac) else None

            adw = next((b for b in det if b["detector"] == "adwin"), None)
            dlt = rtl["DELTA"][0] if rtl["DELTA"] else None
            series = alarm_series(site, runs[site], t_start, t_end)
            switched = [(m["t_ns"] - off[site]) / 1e9 for m in models if m["t_ns"] / 1e9 > t_start + off[site] / 1e9]
            per_site[site] = {
                "run": runs[site], "seed": ex["seeds"][SITES.index(site)],
                "detect": {d["detector"]: {"seq": d["seq"], "s": rel_s((d["t_ns"] - off[site]) / 1e9)} for d in det},
                "retrain": {"wait": len(rtl["WAIT"]), "delta": len(rtl["DELTA"]), "reject": len(rtl["REJECT"]),
                            "skip": len(rtl["SKIP"]), "no_gain": len(rtl["NOGAIN"]),
                            "reject_detail": rtl["REJECT"][:1],
                            "confirm_s": rel_s((dlt["confirm_t_ns"] - off[site]) / 1e9) if dlt else None,
                            "delta_s": rel_s((dlt["t_ns"] - off[site]) / 1e9) if dlt else None,
                            "train_ms": dlt["train_ms"] if dlt else None, "bytes": dlt["bytes"] if dlt else None,
                            "rows": dlt["rows"] if dlt else None, "labels_used": dlt["labels_used"] if dlt else None,
                            "edge_eval": dlt["eval"] if dlt else None},
                "model_switches_s": [rel_s(t) for t in switched],
                "alarm": {"before_drift": mean_between(series, t_start + 130, (t0 or t_end) - 5),
                          "after_drift_before_update": mean_between(series, (t0 or t_end) + 15, (switched[0] - 2) if switched else t_end),
                          "after_update": mean_between(series, switched[0] + 15, t_end) if switched else None,
                          "series_step5": [[round(t - (t0 or t_start), 1), round(v, 4)] for t, v in series]},
            }
            if adw:
                per_site[site]["detect_adwin_s"] = per_site[site]["detect"]["adwin"]["s"]
        rec = {"experiment": ex["name"], "corrupt": ex.get("corrupt"), "sites": per_site,
               "deltas_received": [{"site": d["site"], "bytes": d["_bytes"],
                                    "recv_s": round(d["recv_mac_ns"] / 1e9 - t0s[d["site"]], 2) if t0s.get(d["site"]) else None}
                                   for d in deltas],
               "release": None}
        if release:
            mt = release["mac_times"]
            recv, src = mt["delta_recv"], release["from_site"]
            release["canary"] = {k: v for k, v in canary.items() if k != "mac_times"}
            release["since_delta_recv_s"] = {k: (round(v - recv, 2) if v else None) for k, v in mt.items()}
            release["since_drift_s"] = {k: (round(v - t0s[src], 2) if (v and t0s.get(src)) else None) for k, v in mt.items()}
            rec["release"] = release
        print("result", json.dumps({k: v for k, v in rec.items() if k != "sites"}, ensure_ascii=False)[:1500], flush=True)
        for s in SITES:
            ps = per_site[s]
            print("  ", s, ps["detect"], ps["retrain"]["delta"], ps["retrain"]["reject"], ps["alarm"]["before_drift"],
                  ps["alarm"]["after_drift_before_update"], ps["alarm"]["after_update"], flush=True)
        results.append(rec)
        reset(base_ref)
        time.sleep(10)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path": "엣지 sim → select(ADWIN) → local/events/drift → edge-retrain(qc 6구간 정상 확인, PCA 재적합) → updates/s0 → 브리지 → 중앙 MQTT → Mac 컨트롤러(병합·MLflow·ORAS·cosign) → Gitea fleet → Argo CD → 엣지 model-agent → select 모델 교체",
        "rate": RATE, "count": COUNT, "drift_at": DRIFT_AT, "shift": SHIFT,
        "canary": {"canary": rel.CANARY, "rest": rel.REST, "health_s": rel.HEALTH_S, "settle_s": rel.SETTLE_S,
                   "healthy_max": rel.HEALTHY_MAX, "unhealthy_fast": rel.UNHEALTHY_FAST},
        "base_ref": base_ref, "clock_offsets_vs_mac": clocks,
        "note": "_s 는 사이트의 드리프트 주입(fault 는 첫 고장 시작, sim 시작 + seq/20 근사) 뒤 초. release.since_drift_s 는 Δ 를 낸 사이트 기준이다. alarm 은 edge_select_alarm_ratio(최근 200건 중 점수 > 임계값 비율)의 5초 간격 평균이다. offline_eval 은 중앙 합성 신호(6,000건)로 본 옛·새 분포 오경보율과 BWT(옛 분포 정확도 변화)다",
        "experiments": results}, ensure_ascii=False, indent=2) + "\n")
    print("wrote", OUT, flush=True)


if __name__ == "__main__":
    main()
