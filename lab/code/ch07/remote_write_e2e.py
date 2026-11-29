"""7장 엣지 Prometheus Agent → 중앙 remote write 실측.

1. 도착 지연: 엣지 Agent 가 긁은 표본(edge_stats_up, 5초 주기)이 중앙에서 질의될 때까지 걸린 시간.
   0.2초마다 중앙에 timestamp(edge_stats_up) 를 물어 새 표본을 처음 본 Mac 시각 - 표본 시각(엣지 시계 보정)을 잰다
2. 업링크 양: Agent 의 prometheus_remote_storage_bytes_total·samples_total 증가율(압축 후 바이트)과 사이트별 시계열 수
3. 단절: site-a 를 OUTAGE_S 초 끊었다 이은 뒤, 끊긴 동안의 표본이 빠짐없이 중앙에 채워지는지와 따라잡는 데 걸린 시간
Mac 에서 실행한다. 터널(19090)이 열려 있어야 한다
  lab/.venv/bin/python -u lab/code/ch07/remote_write_e2e.py
결과: lab/results/ch07/remote_write_e2e.json
"""
import json
import os
import statistics
import subprocess
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(os.environ.get("OUT", ROOT / "results" / "ch07" / "remote_write_e2e.json"))
PROM = "http://127.0.0.1:19090"
EDGE_NODE = ROOT / "infra" / "edge" / "edge-node.sh"
SITES = ("site-a", "site-b")
LAT_S = int(os.environ.get("LAT_S", "120"))
OUTAGE_S = int(os.environ.get("OUTAGE_S", "60"))
TRIALS = int(os.environ.get("TRIALS", "3"))
SCRAPE_S = 5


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


def q(query: str, **extra) -> list:
    url = f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": query, **extra})
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read())["data"]["result"]


def latest_ts() -> dict:
    return {r["metric"]["site"]: float(r["value"][1]) for r in q("timestamp(edge_stats_up)")}


def pct(xs: list[float], p: float) -> float:
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 3)


def arrival(off: dict) -> dict:
    seen = {s: set() for s in SITES}
    lat = {s: [] for s in SITES}
    t_end = time.time() + LAT_S
    while time.time() < t_end:
        now = time.time_ns()
        for s, ts in latest_ts().items():
            if s in seen and ts not in seen[s]:
                seen[s].add(ts)
                # 표본 시각은 엣지 시계다. Mac 시계로 옮겨 뺀다
                lat[s].append((now - (int(ts * 1e9) - off[s])) / 1e9)
        time.sleep(0.2)
    # 처음 본 표본은 시작 전에 이미 와 있던 것이라 뺀다
    return {s: {"samples": len(v[1:]), "p50_s": pct(v[1:], .5), "p95_s": pct(v[1:], .95), "max_s": pct(v[1:], 1),
                "mean_s": round(statistics.mean(v[1:]), 3)} for s, v in lat.items() if len(v) > 2}


def uplink() -> dict:
    out = {}
    for s in SITES:
        sel = f'{{site="{s}",job="prom-agent"}}'
        b = q(f"rate(prometheus_remote_storage_bytes_total{sel}[5m])")
        n = q(f"rate(prometheus_remote_storage_samples_total{sel}[5m])")
        series = q(f'count({{site="{s}"}})')
        out[s] = {"bytes_per_s": round(float(b[0]["value"][1]), 1) if b else None,
                  "samples_per_s": round(float(n[0]["value"][1]), 2) if n else None,
                  "series": int(series[0]["value"][1]) if series else None}
        if out[s]["bytes_per_s"] and out[s]["samples_per_s"]:
            out[s]["bytes_per_sample"] = round(out[s]["bytes_per_s"] / out[s]["samples_per_s"], 2)
    return out


def outage(off: dict, trial: int) -> dict:
    site = "site-a"
    time.sleep(10)
    t_cut = time.time()
    subprocess.run([str(EDGE_NODE), "cut", site], check=True, capture_output=True)
    time.sleep(OUTAGE_S)
    subprocess.run([str(EDGE_NODE), "heal", site], check=True, capture_output=True)
    t_heal = time.time()
    first_new, caught = None, None
    t_end = t_heal + 300
    while time.time() < t_end:
        ts = latest_ts().get(site, 0) - off[site] / 1e9   # Mac 시계로 옮긴 최신 표본 시각
        if first_new is None and ts > t_cut:
            first_new = time.time()
        if ts > t_heal:
            caught = time.time()
            break
        time.sleep(0.2)
    time.sleep(15)
    # 단절 전후 구간 표본 수를 센다(끊긴 동안의 표본이 WAL 에서 다 왔는지)
    lo, hi = t_cut - 30, t_heal + 30
    rng = q(f'edge_stats_up{{site="{site}"}}[{int(hi - lo) + 1}s]', time=f"{hi:.3f}")
    stamps = [float(v[0]) - off[site] / 1e9 for v in rng[0]["values"]] if rng else []
    stamps = [t for t in stamps if lo <= t <= hi]
    gaps = [round(b - a, 2) for a, b in zip(stamps, stamps[1:]) if b - a > SCRAPE_S * 1.5]
    during = [t for t in stamps if t_cut <= t <= t_heal]
    return {"trial": trial, "outage_s": OUTAGE_S,
            "samples_window": len(stamps), "expected_window": int((hi - lo) / SCRAPE_S),
            "samples_during_cut": len(during), "expected_during_cut": int(OUTAGE_S / SCRAPE_S),
            "gaps_over_1.5x_scrape_s": gaps,
            "first_backlog_after_heal_s": round(first_new - t_heal, 2) if first_new else None,
            "caught_up_after_heal_s": round(caught - t_heal, 2) if caught else None}


def main() -> None:
    loop = "while read l; do date +%s%N; done"
    clocks = {s: clock_offset(["docker", "exec", "-i", f"kubeedge-{s}", "bash", "-c", loop]) for s in SITES}
    off = {k: int(v["offset_ms"] * 1e6) for k, v in clocks.items()}
    print("clocks", clocks, flush=True)
    lat = arrival(off)
    print("arrival", json.dumps(lat), flush=True)
    up = uplink()
    print("uplink", json.dumps(up), flush=True)
    outs = []
    for i in range(TRIALS):
        outs.append(outage(off, i))
        print("outage", json.dumps(outs[-1]), flush=True)
        time.sleep(30)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "path": "엣지 Prometheus Agent(scrape 5s, batch_send_deadline 1s) → SSH 터널 19090 → serverlb → NodePort 30909 → 중앙 Prometheus",
        "clock_offsets_vs_mac": clocks, "arrival": lat, "uplink": up, "outage": outs,
        "note": "arrival 은 Mac 에서 0.2초 주기로 본 값이라 +0~0.2초 오차가 있다. 표본 시각은 엣지 Agent 의 스크레이프 시각이다"},
        ensure_ascii=False, indent=2) + "\n")
    print("wrote", OUT, flush=True)


if __name__ == "__main__":
    main()
