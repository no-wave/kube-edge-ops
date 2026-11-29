"""9장 늦게 오는 라벨 실측.

엣지 sensor-sim(FAULTS=1)이 고장 구간을 띄엄띄엄 넣고 라벨을 늦게 낸다(지표만 올리기 모드, 원시 값은 local/sensors/s0)
  qc     200건(10초) 구간마다 공정 검사 결과. 지연 로그정규 중앙값 20초, sigma 0.5
  maint  고장 구간마다 정비 기록. 지연 중앙값 90초, sigma 0.6. 둘 다 400초에서 자른다
엣지 labeler 가 원시 값을 보관했다가 라벨과 묶고 fault 전부 + normal 10% 만 labeled/s0 로 올린다(보관 RETAIN_S, 기본 300초. 첫 실측은 120초)
  → 브리지 → 중앙 MQTT → ingest-labeled → Kafka sensor-labeled
잰 것
  라벨 지연(구간 끝 → 엣지 도착), 보관 기간 격자(30·60·120·300·600초)별 조인 성공률
  Kafka 도착(구간 끝 → 적재, LogAppendTime), 고장 시작 → 첫 fault 라벨 표본 적재, 8장 select 첫 감지와 비교
  업링크: 엣지 eth0 tx_bytes(대기 대비)와 labeler 가 올린 본문 바이트
Mac 에서 실행한다
  lab/.venv/bin/python -u lab/code/ch09/late_label_e2e.py
결과: lab/results/ch09/late_label_e2e.json
"""
import json
import os
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(os.environ.get("OUT", ROOT / "results" / "ch09" / "late_label_e2e.json"))
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
IMAGE = "registry.cl-al-ops.local/apps/sensor-sim:0.3.0@sha256:827da5dd9d1247197638a37e377de9685f9bbad8183c28a80c2582c31a927ef0"
RATE = 20
COUNT = int(os.environ.get("COUNT", "12000"))         # 10분
IDLE_S = 60
GRID = ("30", "60", "120", "300", "600")
RETAIN_S = int(os.environ.get("RETAIN_S", "300"))   # 엣지 labeler DaemonSet 의 RETAIN_S 와 맞춘다(첫 실측은 120)
ROUNDS = [[("site-a", 1), ("site-b", 2)], [("site-a", 3), ("site-b", 4)]]
ROUNDS = ROUNDS[: int(os.environ.get("ROUNDS", len(ROUNDS)))]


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


def tx_bytes(site: str) -> int:
    return int(sh("docker", "exec", f"kubeedge-{site}", "cat", "/sys/class/net/eth0/statistics/tx_bytes"))


def pod_on(app: str, site: str) -> str:
    return kubectl("-n", "edge", "get", "pods", "-l", f"app={app}", "--field-selector", f"spec.nodeName={site}",
                   "-o", "jsonpath={.items[0].metadata.name}")


def tagged(text: str, tag: str) -> list[dict]:
    return [json.loads(l[len(tag) + 1:]) for l in text.splitlines() if l.startswith(tag + " ")]


def start_sim(site: str, run: str, seed: int) -> str:
    env = {"SITE": site, "RUN_ID": run, "RATE": RATE, "COUNT": COUNT, "SEED": seed, "TOPIC": "local/sensors/s0",
           "FAULTS": 1}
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


def kafka_records() -> list[tuple[int, dict]]:
    """sensor-labeled 전체를 읽어 (LogAppendTime ms, 본문)을 낸다. 본문은 rows 를 빼고 돌려받는다."""
    script = ("import sys,json\n"
              "for l in sys.stdin:\n"
              "  ts,_,v=l.rstrip('\\n').partition('\\t')\n"
              "  if not ts.startswith('LogAppendTime:'): continue\n"
              "  b=json.loads(v); n=len(v); b.pop('rows',None); b['_bytes']=n\n"
              "  print(ts.split(':')[1]+'\\t'+json.dumps(b))\n")
    cmd = ("export KUBECONFIG=~/.kube/cl-al-ops.yaml; "
           "P=$(kubectl -n data get pods -l strimzi.io/kind=Kafka,strimzi.io/broker-role=true -o name | head -1); "
           "kubectl -n data exec $P -- bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 "
           "--topic sensor-labeled --from-beginning --timeout-ms 20000 --property print.timestamp=true 2>/dev/null "
           f"| python3 -c \"{script}\"")
    out = sh("ssh", "h200", cmd)
    res = []
    for l in out.splitlines():
        ts, _, v = l.partition("\t")
        res.append((int(ts), json.loads(v)))
    return res


def pct(xs: list[float], p: float):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 2)


def summarize(xs: list[float]) -> dict:
    return {"n": len(xs), "p50": pct(xs, .5), "p90": pct(xs, .9), "max": pct(xs, 1),
            "mean": round(statistics.mean(xs), 2) if xs else None}


def main() -> None:
    loop = "while read l; do date +%s%N; done"
    clocks = {"server": clock_offset(["ssh", "h200", f"bash -c '{loop}'"])}
    for s in ("site-a", "site-b"):
        clocks[s] = clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "bash", "-c", loop])
    off = {k: int(v["offset_ms"] * 1e6) for k, v in clocks.items()}
    print("clocks", clocks, flush=True)
    stamp = time.strftime("%H%M%S")
    runs = []
    for i, rnd in enumerate(ROUNDS):
        idle0 = {s: tx_bytes(s) for s, _ in rnd}
        time.sleep(IDLE_S)
        idle = {s: (tx_bytes(s) - idle0[s]) / IDLE_S for s, _ in rnd}
        since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        pods, tx0 = {}, {}
        for site, seed in rnd:
            run = f"l{stamp}-{i}-{site}"
            tx0[site] = (tx_bytes(site), time.time())
            pods[run] = (site, seed, start_sim(site, run, seed))
            print("start", run, seed, flush=True)
        tx = {}
        for run, (site, seed, name) in pods.items():
            t_end = time.time() + COUNT / RATE + 600
            while time.time() < t_end:
                if kubectl("-n", "edge", "get", "pod", name, "-o", "jsonpath={.status.phase}", check=False) in ("Succeeded", "Failed"):
                    break
                time.sleep(3)
            b0, t0w = tx0[site]
            tx[site] = {"bytes": tx_bytes(site) - b0, "seconds": round(time.time() - t0w, 1)}
        time.sleep(15)
        recs = kafka_records()
        for run, (site, seed, name) in pods.items():
            simlog = kubectl("-n", "edge", "logs", name)
            faults = tagged(simlog, "FAULT")
            done = tagged(simlog, "DONE")[0]
            kubectl("-n", "edge", "delete", "pod", name, "--wait=false")
            labels = [b for b in tagged(kubectl("-n", "edge", "logs", pod_on("edge-labeler", site), f"--since-time={since}"), "LABEL")
                      if b["run"] == run]
            dets = [b for b in tagged(kubectl("-n", "edge", "logs", pod_on("edge-select", site), f"--since-time={since}"), "DETECT")
                    if b["run"] == run]
            ks = [(ts, b) for ts, b in recs if b["run"] == run]
            per_kind = {}
            for kind in ("qc", "maint"):
                L = [b for b in labels if b["kind"] == kind]
                K = [(ts, b) for ts, b in ks if b["kind"] == kind]
                # Kafka 적재(서버 시계 ms) - 구간 끝(엣지 시계 ns), 둘 다 Mac 시계로 옮긴다
                e2e = [((ts * 10**6 - off["server"]) - (b["event_end_ts_ns"] - off[site])) / 1e9 for ts, b in K]
                per_kind[kind] = {
                    "labels": len(L), "fault": sum(b["label"] == "fault" for b in L),
                    "delay_s": summarize([b["delay_s"] for b in L]),
                    "oldest_age_s": summarize([b["oldest_age_s"] for b in L if b["oldest_age_s"] is not None]),
                    "join_rate": {g: round(sum(b["joined"][g] for b in L) / len(L), 3) if L else None for g in GRID},
                    "uploaded": sum(b["uploaded"] for b in L), "uploaded_bytes": sum(b["bytes"] for b in L),
                    "kafka_records": len(K), "kafka_unique": len({(b["seq_start"], b["seq_end"]) for _, b in K}),
                    "end_to_kafka_s": summarize(e2e)}
            # 고장 구간별: 시작 → 첫 fault 라벨 표본 Kafka 적재. 시작 시각은 seq 로 계산한다(초당 20건)
            sim_t0 = min((b["event_end_ts_ns"] - b["seq_end"] * 10**9 // RATE for _, b in ks), default=None)
            episodes = []
            for f in faults:
                t_start = sim_t0 + f["start"] * 10**9 // RATE if sim_t0 else None
                firsts = {}
                for kind in ("qc", "maint"):
                    hit = [ts for ts, b in ks if b["kind"] == kind and b["label"] == "fault"
                           and b["seq_start"] <= f["end"] and b["seq_end"] >= f["start"]]
                    firsts[kind] = round(((min(hit) * 10**6 - off["server"]) - (t_start - off[site])) / 1e9, 2) if (hit and t_start) else None
                episodes.append({**f, "first_label_in_kafka_s": firsts})
            first = faults[0] if faults else None
            det = {d["detector"]: round((d["seq"] - first["start"]) / RATE, 2) for d in dets} if first else {}
            v = tx[site]
            up_bytes = sum(per_kind[k]["uploaded_bytes"] for k in per_kind)
            rec = {"run": run, "site": site, "seed": seed, "sent": done["sent"], "labels_sent": done["labels"],
                   "faults": len(faults), "fault_rows": sum(f["end"] - f["start"] + 1 for f in faults),
                   "per_kind": per_kind, "episodes": episodes,
                   "first_episode_select_detect_s": det,
                   "uplink": {"tx_bytes": v["bytes"], "seconds": v["seconds"], "bytes_per_s": round(v["bytes"] / v["seconds"], 1),
                              "idle_bytes_per_s": round(idle[site], 1),
                              "over_idle_bytes_per_s": round(v["bytes"] / v["seconds"] - idle[site], 1),
                              "labeled_payload_bytes": up_bytes,
                              "labeled_payload_bytes_per_s": round(up_bytes / v["seconds"], 1)}}
            print("result", json.dumps(rec, ensure_ascii=False), flush=True)
            runs.append(rec)
        time.sleep(10)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path": f"엣지 sim(local/sensors, local/labels) → labeler(보관 {RETAIN_S}초, fault 전부 + normal 10%) → labeled/s0 → 브리지 → 중앙 MQTT → ingest-labeled → Kafka sensor-labeled",
        "rate": RATE, "count": COUNT,
        "label_delay": {"qc": {"median_s": 20, "sigma": 0.5, "segment_rows": 200}, "maint": {"median_s": 90, "sigma": 0.6},
                        "cap_s": 400},
        "retain_s": RETAIN_S, "retain_grid_s": [int(g) for g in GRID], "normal_keep": 0.1,
        "clock_offsets_vs_mac": clocks,
        "note": "delay_s 는 구간 끝 → 엣지 도착(엣지 시계). oldest_age_s 는 라벨 도착 때 구간 첫 행이 버퍼에 머문 시간(보관 기간이 이보다 길어야 묶인다). end_to_kafka_s·first_label_in_kafka_s 는 Kafka LogAppendTime(ms)을 Mac 시계로 옮겨 뺀 값이다. first_episode_select_detect_s 는 8장 select 가 첫 고장 구간을 잡은 seq 를 초로 바꾼 값(select 는 실행마다 처음 한 번만 판정한다)",
        "runs": runs}, ensure_ascii=False, indent=2) + "\n")
    print("wrote", OUT, flush=True)


if __name__ == "__main__":
    main()
