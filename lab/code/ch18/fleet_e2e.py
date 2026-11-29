"""18장 플릿 통합 실측 — 세 루프를 두 사이트에서 함께 돌리고 site-b 를 끊었다 잇는다.

  0~DUR 초   두 사이트: sensor-sim(20건/초, qc 라벨, 드리프트 없음) + camera-sim(10장/초, noise·blur 강도 3)
             site-a: slm-client(memory+rules, 과제 N 건, 16·17장 스냅샷·규칙집)
  CUT 초     site-b 망 단절 → HEAL 초 복구
재는 것
  업링크: 사이트별 eth0 tx(대기 60초 대비)와 루프별 본문 바이트(Prometheus: AL 후보·라벨 표본·remote write)
  오프라인: site-b 끊긴 동안 고른 AL 후보가 복구 뒤 중앙 autolabel 에 닿기까지, 센서 지표 빈틈, 노드 NotReady·Ready 시각
  버전 편차: 사이트별로 실제 도는 IoT 모델·비전 모델·SLM·규칙집 다이제스트와 fleet(lab/fleet) 의도 비교
  KPI 표(라벨당 이득·BWT)는 kpi.py 가 장별 결과 JSON 에서 모은다
전제: 터널(6550·11883·15000·19090), port-forward 없음
  lab/.venv/bin/python -u lab/code/ch18/fleet_e2e.py <slm_client_digest>
결과: lab/results/ch18/fleet_e2e.json
"""
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
sys.path.insert(0, str(ROOT / "code" / "ch10"))
sys.path.insert(0, str(ROOT / "code" / "ch17"))
import al_select_e2e as ase  # noqa: E402

OUT = ROOT / "results" / "ch18" / "fleet_e2e.json"
PROM = "http://127.0.0.1:19090"
SIM = "registry.cl-al-ops.local/apps/sensor-sim:0.4.0@sha256:d12de959d66614d79bef7f702763fde32a2f4b31111d3e556c2abc789de102fe"
DUR, CUT, HEAL = int(os.environ.get("DUR", "600")), int(os.environ.get("CUT", "180")), int(os.environ.get("HEAL", "300"))
N_SLM = int(os.environ.get("N_SLM", "30"))
SITES = ase.SITES


def prom(q: str, t: float | None = None) -> list:
    p = {"query": q} | ({"time": f"{t:.3f}"} if t else {})
    with urllib.request.urlopen(f"{PROM}/api/v1/query?" + urllib.parse.urlencode(p), timeout=20) as r:
        return json.loads(r.read())["data"]["result"]


def prom_range(q: str, start: float, end: float, step: float) -> list:
    p = {"query": q, "start": f"{start:.0f}", "end": f"{end:.0f}", "step": f"{step:g}"}
    with urllib.request.urlopen(f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode(p), timeout=30) as r:
        return json.loads(r.read())["data"]["result"]


def by_site(res: list) -> dict:
    return {x["metric"].get("site"): round(float(x["value"][1]), 1) for x in res}


def start_sim(site: str, run: str, seed: int) -> str:
    env = {"SITE": site, "RUN_ID": run, "RATE": 20, "COUNT": DUR * 20, "SEED": seed, "TOPIC": "local/sensors/s0", "LABELS": 1}
    name = f"sim-{run}"
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "edge", "labels": {"app": "sensor-sim", "run": run}},
           "spec": {"hostNetwork": True, "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/site": site},
                    "tolerations": [{"key": "node-role.kubernetes.io/edge", "operator": "Exists", "effect": "NoSchedule"}],
                    "containers": [{"name": "sim", "image": SIM, "imagePullPolicy": "IfNotPresent",
                                    "env": [{"name": k, "value": str(v)} for k, v in env.items()]}]}}
    ase.kubectl("apply", "-f", "-", inp=json.dumps(pod))
    ase.kubectl("-n", "edge", "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=180s")
    return name


def running_versions() -> dict:
    """사이트별로 실제 도는 판본. IoT 는 엣지 select 가 낸 지표, 비전·SLM 은 파드가 쓰는 ConfigMap·init 환경."""
    out = {s: {} for s in SITES}
    for x in prom("max by (site, digest) (edge_select_model_info)"):
        out.setdefault(x["metric"]["site"], {})["iot_model"] = x["metric"]["digest"].replace("sha256_", "sha256:")  # 라벨 값은 : 대신 _
    for s in SITES:
        p = ase.pod_on("edge-vision", s)
        spec = json.loads(ase.kubectl("-n", "edge", "get", "pod", p, "-o", "json"))["spec"]
        for c in spec["containers"]:
            for e in c.get("env", []):
                ref = e.get("valueFrom", {}).get("configMapKeyRef")
                if e["name"] == "MODEL_REF" and ref:
                    out[s]["vision_model"] = ase.kubectl("-n", "edge", "get", "cm", ref["name"], "-o", f"jsonpath={{.data.{ref['key']}}}").split("@")[-1]
    slm = json.loads(ase.kubectl("-n", "edge", "get", "pods", "-l", "app=edge-slm", "-o", "json"))["items"]
    for p in slm:
        site = p["spec"].get("nodeName")
        for c in p["spec"].get("initContainers", []):
            for e in c.get("env", []):
                if e["name"] == "DIGEST":
                    out.setdefault(site, {})["slm_model"] = e["value"]
    return out


def desired_versions() -> dict:
    """fleet(lab/fleet) 와 출고 기록이 뜻하는 판본."""
    fleet = ROOT / "fleet" / "apps"
    want = {}
    for s in SITES:
        w = {}
        k = (fleet / "edge-vision" / "overlays" / s / "kustomization.yaml").read_text()
        for line in k.splitlines():
            if "MODEL_REF=" in line:
                w["vision_model"] = line.split("@")[-1].strip().strip('"')
                break
        mk = fleet / "edge-model" / "overlays" / s / "kustomization.yaml"
        if mk.exists():
            for line in mk.read_text().splitlines():
                if "MODEL_REF=" in line:
                    w["iot_model"] = line.split("@")[-1].strip().strip('"')
                    break
        want[s] = w
    want["site-a"]["slm_model"] = json.loads((ROOT / "results" / "ch16" / "sign_slm.json").read_text())["digest"]
    want["experience"] = json.loads((ROOT / "fleet" / "apps" / "edge-slm" / "experience.json").read_text())["version"]
    return want


def skew(run: dict, want: dict) -> dict:
    rows = {}
    for s in SITES:
        for k, v in want[s].items():
            rows[f"{s}/{k}"] = {"want": v, "running": run.get(s, {}).get(k), "match": run.get(s, {}).get(k) == v}
    kinds = {k for s in SITES for k in run.get(s, {})}
    distinct = {k: len({run[s].get(k) for s in SITES if run.get(s, {}).get(k)}) for k in kinds}
    return {"items": rows, "mismatch": sum(not r["match"] for r in rows.values()), "distinct_per_kind": distinct}


def node_ready_series(site: str, t0: float, end: float) -> list:
    """노드 Ready 상태 변화 시각(Mac 시계, t0 기준 초)."""
    out, last = [], None
    while time.time() < end:
        st = ase.kubectl("get", "node", site, "-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}", check=False)
        if st != last:
            out.append({"t": round(time.time() - t0, 1), "ready": st})
            last = st
        time.sleep(2)
    return out


def main() -> None:
    slm_client = sys.argv[1]
    rid = time.strftime("f18-%H%M%S")
    res = {"run": rid, "dur_s": DUR, "cut_s": CUT, "heal_s": HEAL}
    ase.set_quota(ase.QUOTA)
    res["versions_before"] = {"running": running_versions(), "want": desired_versions()}
    res["skew_before"] = skew(res["versions_before"]["running"], res["versions_before"]["want"])
    print("skew", res["skew_before"]["mismatch"], res["skew_before"]["distinct_per_kind"], flush=True)
    off = ase.offsets()
    res["clock"] = off
    idle0 = {s: ase.tx_bytes(s) for s in SITES}
    time.sleep(60)
    idle = {s: (ase.tx_bytes(s) - idle0[s]) / 60 for s in SITES}
    since = ase.now_iso()
    t0 = time.time()
    tx0 = {s: ase.tx_bytes(s) for s in SITES}
    pods = []
    for i, s in enumerate(SITES):
        pods.append(start_sim(s, f"{rid}-{s}", 31 + i))
        k = ase.KIND[s]
        pods.append(ase.start_cam(s, f"{rid}-{s}", DUR * ase.FPS, f"0:none:0,600:{k}:3"))
    # LLM 루프(site-a): 17장 클라이언트를 그대로 쓴다
    import experience_edge_e2e as ee  # noqa: E402
    mem = json.loads((ROOT / "results" / "ch16" / "snapshot_m16-s0.json").read_text())["digest"]
    good = json.loads((ROOT / "results" / "ch17" / "release_e1.json").read_text())["publish"]["digest"]
    import threading
    slm_res = {}
    th = threading.Thread(target=lambda: slm_res.update(ee.client(f"slm-{rid}", good, mem, slm_client, N_SLM)), daemon=True)
    th.start()
    t_start = time.time() - t0
    time.sleep(max(0, CUT - (time.time() - t0)))
    # docker network disconnect·connect 는 eth0 를 새로 만들어 tx 카운터가 0 에서 다시 시작한다. 구간별로 더한다
    tx_cut = {s: ase.tx_bytes(s) for s in SITES}
    t_cut = time.time()
    ase.sh(str(ROOT / "infra" / "edge" / "edge-node.sh"), "cut", "site-b")
    ready = node_ready_series("site-b", t0, t0 + HEAL)
    t_heal = time.time()
    ase.sh(str(ROOT / "infra" / "edge" / "edge-node.sh"), "heal", "site-b")
    tx_heal = {s: ase.tx_bytes(s) for s in SITES}
    ready += node_ready_series("site-b", t0, t0 + HEAL + 120)
    ase.wait_done(pods, DUR + 300)
    # eth0 는 sim·카메라가 끝난 시각까지만 잰다(뒤의 SLM 단독 구간은 빼고)
    t_sim = time.time()
    tx_sim = {s: ase.tx_bytes(s) for s in SITES}
    th.join(timeout=3600)
    time.sleep(30)
    t_end = time.time()
    tx = {}
    for s in SITES:
        if s == "site-b":  # 끊기 전 구간 + 다시 붙은 뒤 구간(새 카운터는 tx_heal 에서 시작)
            tx[s] = ((tx_cut[s] - tx0[s]) + (tx_sim[s] - tx_heal[s])) / (t_sim - t0)
        else:
            tx[s] = (tx_sim[s] - tx0[s]) / (t_sim - t0)
    res["t"] = {"t0_unix": round(t0, 3), "start": round(t_start, 1), "cut": round(t_cut - t0, 1), "heal": round(t_heal - t0, 1),
                "sim_done": round(t_sim - t0, 1), "end": round(t_end - t0, 1)}
    res["eth0_raw"] = {"tx0": tx0, "tx_cut": tx_cut, "tx_heal": tx_heal, "tx_sim": tx_sim}
    res["node_ready"] = ready
    res["uplink"] = {
        "eth0_Bps": {s: {"idle": round(idle[s], 1), "run": round(tx[s], 1), "delta": round(tx[s] - idle[s], 1)} for s in SITES},
        "loop_bytes": {
            "vision_candidates": by_site(prom(f"sum by (site) (increase(edge_al_upload_bytes_total[{int(t_end - t0)}s]))", t_end)),
            "iot_labels": by_site(prom(f"sum by (site) (increase(edge_labeler_upload_bytes_total[{int(t_end - t0)}s]))", t_end)),
            "metrics_remote_write": by_site(prom(f"sum by (site) (increase(prometheus_remote_storage_bytes_total[{int(t_end - t0)}s]))", t_end))}}
    # 끊긴 동안의 엣지 지표가 복구 뒤 채워졌는가. 원시 표본(edge_stats_up, 5초 주기)을 범위 선택자로 읽어 센다
    raw = prom(f'edge_stats_up{{site="site-b"}}[{int(t_end - t0)}s]', t_end)
    ts = [float(a) for a, _ in raw[0]["values"]] if raw else []
    in_cut = [x for x in ts if t_cut <= x <= t_heal]
    gaps = [round(b - a, 1) for a, b in zip(ts, ts[1:]) if b - a > 15]
    res["offline"] = {"metrics_samples_in_cut": len(in_cut), "metrics_expected_in_cut": round((t_heal - t_cut) / 5),
                      "metrics_gaps_over_15s": gaps}
    # 끊긴 동안 고른 AL 후보가 중앙 autolabel 에 닿은 시각
    run_b = f"{rid}-site-b"
    _, selects, _, _ = ase.collect("site-b", run_b, since, since)
    srv_minus_b = off["server"]["offset_ms"] - off["site-b"]["offset_ms"]
    cut_w = [w for w in selects if t_cut * 1e9 <= w["t_ns"] - off["site-b"]["offset_ms"] * 1e6 <= t_heal * 1e9]
    cut_seqs = {q for w in cut_w for q in w["picks"][w["active"]]}
    hl = ase.logs("hitl", "deploy/autolabel", None, since)
    got = [x for x in ase.tagged(hl, "AUTO") + ase.tagged(hl, "HUMAN_TASK") if x["run"] == run_b]
    late = [(x["ingest_ts_ns"] - srv_minus_b * 1e6) / 1e9 - t_heal for x in got if x["seq"] in cut_seqs]
    up_b = {q for w in selects for q in w["picks"][w["active"]]}
    res["offline"].update({"site_b_uploads": len(up_b), "site_b_received": len({x["seq"] for x in got} & up_b),
                           "site_b_lost": len(up_b - {x["seq"] for x in got}), "cut_window_uploads": len(cut_seqs),
                           "cut_uploads_arrival_after_heal_s": {"min": ase.pct(late, 0), "p50": ase.pct(late, 50), "max": ase.pct(late, 100)},
                           "stale_windows": sum(1 for w in selects if w.get("stale"))})
    run_a = f"{rid}-site-a"
    _, sel_a, _, _ = ase.collect("site-a", run_a, since, since)
    up_a = {q for w in sel_a for q in w["picks"][w["active"]]}
    got_a = {x["seq"] for x in ase.tagged(hl, "AUTO") + ase.tagged(hl, "HUMAN_TASK") if x["run"] == run_a}
    res["offline"]["site_a_uploads"], res["offline"]["site_a_received"] = len(up_a), len(got_a & up_a)
    res["slm"] = {k: v for k, v in slm_res.items() if k != "tasks"}
    res["versions_after"] = {"running": running_versions(), "want": desired_versions()}
    res["skew_after"] = skew(res["versions_after"]["running"], res["versions_after"]["want"])
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print(json.dumps({k: res[k] for k in ("t", "uplink", "offline", "skew_after")}, ensure_ascii=False, indent=1)[:4000])


if __name__ == "__main__":
    main()
