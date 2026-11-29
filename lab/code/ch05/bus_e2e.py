"""5장 데이터 버스 종단 간 실측 — 엣지 생성기 → 엣지 NanoMQ → 브리지(SSH 터널) → 중앙 NanoMQ → ingest → Kafka.

Mac 에서 실행한다. 터널(tunnel.sh)·엣지 버스(edge-bus.sh)·중앙 ingest 가 떠 있어야 한다.
  1. 시계 보정: 엣지 컨테이너(Docker VM)와 서버의 시계를 Mac 시계와 비교한다(왕복이 가장 짧은 표본)
  2. 정상 부하: site-a·site-b 에서 동시에 RATE 로 COUNT 건을 낸다. 엣지 eth0 송신 바이트도 잰다
  3. 단절: site-a 에서 내는 도중 OUTAGE_S 초 동안 망을 끊었다 잇는다. TRIALS 번 되풀이한다
  4. Kafka 를 처음부터 읽어(kafka_probe.py) 유실·중복·순서·지연·복구 시간을 센다
결과는 lab/results/ch05/bus_e2e.json 에 쓴다.
"""
import json
import os
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results" / "ch05" / "bus_e2e.json"
EDGE_NODE = ROOT / "infra" / "edge" / "edge-node.sh"
PROBE = Path(__file__).with_name("kafka_probe.py")
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
IMAGE = "registry.cl-al-ops.local/apps/sensor-sim:0.1.0@sha256:d73ea393d06affd76d093a04729d505a7c662b84805923c08c02e5202125d7e3"  # 엣지 Zot 미러로 받는다(6장)

STEADY_RATE, STEADY_COUNT = 50, 3000      # 사이트마다 초당 50건, 60초
IDLE_S = 60                               # 업링크 기준선(생성기 없이)
OUT_RATE, OUT_COUNT = 20, 3600            # 단절 시험: 초당 20건, 180초
CUT_AFTER_S, OUTAGE_S, TRIALS = 30, 60, 3
# 짧은 시험용 덮어쓰기: OUTAGE_S=20 TRIALS=1 SKIP_STEADY=1 OUT=/tmp/x.json python bus_e2e.py
OUT_COUNT = int(os.environ.get("OUT_COUNT", OUT_COUNT))
OUTAGE_S = int(os.environ.get("OUTAGE_S", OUTAGE_S))
TRIALS = int(os.environ.get("TRIALS", TRIALS))
SKIP_STEADY = os.environ.get("SKIP_STEADY") == "1"
OUT = Path(os.environ.get("OUT", OUT))


def sh(*args: str, inp: str | None = None, check: bool = True) -> str:
    return subprocess.run(list(args), env=ENV, input=inp, capture_output=True, text=True, check=check).stdout


def kubectl(*args: str, **kw) -> str:
    return sh("kubectl", *args, **kw)


def clock_offset(cmd: list[str], n: int = 60) -> dict:
    """cmd 쪽 시계 - Mac 시계(ns). 줄 하나를 보내고 date 응답을 받는 왕복 중 가장 짧은 것을 쓴다."""
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                         stdout=subprocess.PIPE, text=True, bufsize=1)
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


def start_sim(site: str, run: str, rate: int, count: int) -> str:
    name = f"sim-{run}"
    pod = {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "edge", "labels": {"app": "sensor-sim", "run": run}},
        "spec": {
            "hostNetwork": True, "restartPolicy": "Never",
            "nodeSelector": {"cl-al-ops/site": site},
            "tolerations": [{"key": "node-role.kubernetes.io/edge", "operator": "Exists", "effect": "NoSchedule"}],
            "containers": [{
                "name": "sim", "image": IMAGE, "imagePullPolicy": "IfNotPresent",
                "env": [{"name": k, "value": str(v)} for k, v in
                        {"SITE": site, "RUN_ID": run, "RATE": rate, "COUNT": count, "SEED": 0}.items()],
            }],
        },
    }
    kubectl("apply", "-f", "-", inp=json.dumps(pod))
    kubectl("-n", "edge", "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=120s")
    return name


def wait_done(name: str, timeout: float = 600) -> int:
    t_end = time.time() + timeout
    while time.time() < t_end:
        phase = kubectl("-n", "edge", "get", "pod", name, "-o", "jsonpath={.status.phase}", check=False)
        if phase in ("Succeeded", "Failed"):
            break
        time.sleep(3)
    logs = kubectl("-n", "edge", "logs", name)
    done = next(l for l in logs.splitlines() if l.startswith("DONE "))
    kubectl("-n", "edge", "delete", "pod", name, "--wait=false")
    return json.loads(done[5:])["sent"]


def probe(runs: list[str]) -> dict:
    out = kubectl("-n", "data", "exec", "-i", "deploy/ingest", "--", "env", f"PROBE_RUNS={','.join(runs)}",
                  "python", "-", inp=PROBE.read_text())
    line = next(l for l in out.splitlines() if l.startswith("PROBE "))
    return json.loads(line[6:])


def pct(xs: list[float], q: float) -> float:
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(q * len(xs)))], 1)


def summarize(recs: list, sent: int, skew_ns: int) -> dict:
    """skew_ns = 엣지 시계 - 서버 시계. 지연 = 서버 시각 - (엣지 시각 - skew)."""
    seqs = [r[0] for r in recs]
    uniq = set(seqs)
    ooo, mx = 0, -1
    for s in seqs:
        if s < mx:
            ooo += 1
        mx = max(mx, s)
    lat_in = [(r[2] - r[1] + skew_ns) / 1e6 for r in recs]
    lat_k = [(r[3] * 1e6 - r[1] + skew_ns) / 1e6 for r in recs]
    return {
        "sent": sent, "received": len(recs), "unique": len(uniq),
        "lost": sent - len(uniq), "duplicates": len(recs) - len(uniq), "out_of_order": ooo,
        "payload_bytes_mean": round(statistics.mean(r[4] for r in recs), 1),
        "latency_to_ingest_ms": {"p50": pct(lat_in, .5), "p95": pct(lat_in, .95), "p99": pct(lat_in, .99), "max": pct(lat_in, 1)},
        "latency_to_kafka_ms": {"p50": pct(lat_k, .5), "p95": pct(lat_k, .95), "p99": pct(lat_k, .99), "max": pct(lat_k, 1)},
    }


def run_steady(skew: dict) -> dict:
    # 업링크 기준선: 생성기 없이 IDLE_S 초 동안 엣지 eth0 송신 바이트(EdgeCore·브리지 keepalive 등)
    tx0 = {s: tx_bytes(s) for s in skew}
    time.sleep(IDLE_S)
    idle_tx = {s: tx_bytes(s) - tx0[s] for s in skew}

    # 정상 부하
    stamp = datetime.now().strftime("%H%M%S")
    steady_runs = {s: f"steady-{s}-{stamp}" for s in skew}
    tx0 = {s: tx_bytes(s) for s in skew}
    t0 = time.time()
    names = {s: start_sim(s, r, STEADY_RATE, STEADY_COUNT) for s, r in steady_runs.items()}
    sent = {s: wait_done(n) for s, n in names.items()}
    dur = time.time() - t0
    steady_tx = {s: tx_bytes(s) - tx0[s] for s in skew}
    time.sleep(10)
    got = probe(list(steady_runs.values()))
    steady = {}
    for s, r in steady_runs.items():
        res = summarize(got[r], sent[s], skew[s])
        res["edge_tx_bytes"] = steady_tx[s]
        res["edge_tx_bytes_idle_same_duration"] = round(idle_tx[s] * dur / IDLE_S)
        res["edge_tx_bytes_per_msg_over_idle"] = round((steady_tx[s] - idle_tx[s] * dur / IDLE_S) / sent[s], 1)
        steady[s] = res
    print("steady", json.dumps(steady, ensure_ascii=False), flush=True)
    return steady


def main() -> None:
    loop = "while read l; do date +%s%N; done"
    clocks = {"server": clock_offset(["ssh", "h200", f"bash -c '{loop}'"])}
    for s in ("site-a", "site-b"):
        clocks[s] = clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "bash", "-c", loop])
    off = {k: int(v["offset_ms"] * 1e6) for k, v in clocks.items()}
    skew = {s: off[s] - off["server"] for s in ("site-a", "site-b")}
    print("clocks", clocks, flush=True)

    steady = {} if SKIP_STEADY else run_steady(skew)


    # 단절 시험(site-a)
    trials = []
    for i in range(TRIALS):
        run = f"outage-{i}-{datetime.now().strftime('%H%M%S')}"
        name = start_sim("site-a", run, OUT_RATE, OUT_COUNT)
        time.sleep(CUT_AFTER_S)
        cut = time.time_ns()
        sh(str(EDGE_NODE), "cut", "site-a")
        time.sleep(OUTAGE_S)
        heal = time.time_ns()
        sh(str(EDGE_NODE), "heal", "site-a")
        n_sent = wait_done(name)
        time.sleep(20)
        recs = probe([run])[run]
        res = summarize(recs, n_sent, skew["site-a"])
        # Mac 시각 → 엣지·서버 시각
        cut_e, heal_e = cut + off["site-a"], heal + off["site-a"]
        heal_s = heal + off["server"]
        during = [r for r in recs if cut_e <= r[1] <= heal_e]
        after_heal = [r[3] * 1e6 for r in recs if r[3] * 1e6 >= heal_s]
        expected_during = OUT_RATE * OUTAGE_S
        uniq_during = len({r[0] for r in during})
        res.update({
            "trial": i, "outage_s": OUTAGE_S,
            "published_during_cut_expected": expected_during,
            "delivered_from_cut_window": uniq_during,
            "first_arrival_after_heal_s": round((min(after_heal) - heal_s) / 1e9, 2) if after_heal else None,
            "cut_window_drained_after_heal_s": round((max(r[3] * 1e6 for r in during) - heal_s) / 1e9, 2) if during else None,
        })
        trials.append(res)
        print("outage", json.dumps(res, ensure_ascii=False), flush=True)
        time.sleep(15)

    result = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path": "sensor-sim(edge) → NanoMQ 0.25.7(edge) → bridge QoS1 over SSH tunnel → NanoMQ 0.25.7(central) → ingest → Kafka 4.3.2(Strimzi 1.3.1)",
        "clock_offsets_vs_mac": clocks,
        "note_latency": "엣지·서버 시계 차를 보정한 값이다. 보정 오차는 각 rtt_ms 의 절반 이내다",
        "steady": {"rate_per_site": STEADY_RATE, "count_per_site": STEADY_COUNT, "sites": steady},
        "outage": {"site": "site-a", "rate": OUT_RATE, "count": OUT_COUNT, "cut_after_s": CUT_AFTER_S, "trials": trials},
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
