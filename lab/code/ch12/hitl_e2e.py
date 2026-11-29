"""12장 중앙 Teacher 자동 라벨과 사람 검수 실측.

1. 종단 실행: 11장 select 실험과 같은 카메라 일정(두 사이트, 4,800장, 손상 강도 0→1→3→5)으로 엣지가 hybrid 로 고른 후보를
   hitl/autolabel 이 Teacher(Triton GPU)로 라벨링한다. conf ≥ TAU(0.9)는 자동, 나머지는 Label Studio 검수(봇, 건당 5초 가정)
   모든 검수 작업에 답이 달릴 때까지 기다린다
2. TAU 격자: 같은 후보의 Teacher conf·예측으로 TAU 마다 검수 건수와 라벨 정확도를 센다
3. 라벨 출처별 재학습(gain_eval.run_job, 시드 3개): none(seed 만), teacher_all(전부 Teacher), pipeline(실제 출고 라벨),
   tau99(conf ≥ 0.99 만 자동), oracle(전부 참 라벨). 사람 라벨 한 건당 이득을 teacher_all 대비로 본다
Mac 에서 실행한다. 터널과 kubectl -n data port-forward svc/s3 18333:8333 이 있어야 한다
  lab/.venv/bin/python -u lab/code/ch12/hitl_e2e.py
결과: lab/results/ch12/hitl_e2e.json
"""
import json
import os
import sys
import time
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
import al_select_e2e as ase  # noqa: E402
import gain_eval as ge  # noqa: E402

OUT = Path(os.environ.get("OUT", ROOT / "results" / "ch12" / "hitl_e2e.json"))
TAU = 0.9
SECONDS_PER_TASK = 5
TAUS = (0.0, 0.5, 0.7, 0.8, 0.9, 0.95, 0.99, 0.999, 1.01)


def pct(a, q):
    return round(float(np.percentile(a, q)), 3) if len(a) else None


def main() -> None:
    rid = time.strftime("h12-%H%M%S")
    ase.set_quota(ase.QUOTA)
    ase.kubectl("-n", "hitl", "set", "env", "deploy/autolabel", f"TAU={TAU}")
    ase.kubectl("-n", "hitl", "set", "env", "deploy/annotator", f"SECONDS_PER_TASK={SECONDS_PER_TASK}")
    ase.kubectl("-n", "hitl", "rollout", "status", "deploy/autolabel", "--timeout=180s")
    ase.kubectl("-n", "hitl", "rollout", "status", "deploy/annotator", "--timeout=180s")
    time.sleep(10)
    off = ase.offsets()
    since = ase.now_iso()
    frames_n = 4800
    pods, t_start = {}, time.time()
    for s in ase.SITES:
        k = ase.KIND[s]
        pods[s] = ase.start_cam(s, f"{rid}-{s}", frames_n, f"0:none:0,1200:{k}:1,2400:{k}:3,3600:{k}:5")
    ase.wait_done(list(pods.values()), frames_n / ase.FPS + 120)
    t_cam_done = time.time()
    time.sleep(20)
    runs = {f"{rid}-{s}" for s in ase.SITES}

    def hitl_logs():
        text = ase.logs("hitl", "deploy/autolabel", None, since)
        return ([x for x in ase.tagged(text, "AUTO") if x["run"] in runs],
                [x for x in ase.tagged(text, "HUMAN_TASK") if x["run"] in runs],
                [x for x in ase.tagged(text, "HUMAN_LABEL") if x["run"] in runs])
    # 검수 대기열이 빌 때까지(봇은 건당 SECONDS_PER_TASK 초)
    end = time.time() + 3600
    while time.time() < end:
        auto, htask, hlabel = hitl_logs()
        if htask and len({(x["site"], x["seq"]) for x in hlabel}) >= len({(x["site"], x["seq"]) for x in htask}):
            break
        time.sleep(15)
    t_queue_empty = time.time()
    auto, htask, hlabel = hitl_logs()
    ann = [a for a in ase.tagged(ase.logs("hitl", "deploy/annotator", None, since), "ANNOTATE") if a["run"] in runs]

    # 엣지가 올린 후보(hybrid)와 영상 정보
    picks_all, frames_by = [], {}
    for s in ase.SITES:
        frames, selects, _, _ = ase.collect(s, f"{rid}-{s}", since, since)
        by_seq = {f["seq"]: f for f in frames}
        frames_by[s] = by_seq
        for w in selects:
            for q in w["picks"][w["active"]]:
                f = by_seq[q]
                picks_all.append({"site": s, "idx": f["idx"], "kind": f["kind"], "severity": f["sev"],
                                  "seed": ase.SEED[s], "seq": q, "gt": f["gt"], "student_pred": f["pred"]})
    rec = {}
    for x in auto + htask:
        rec[(x["site"], x["seq"])] = {"teacher_pred": x["teacher_pred"], "conf": x["conf"], "routed": "auto" if x in auto else "human",
                                      "t_ns": x["t_ns"], "select_t_ns": x["select_t_ns"], "ingest_ts_ns": x["ingest_ts_ns"],
                                      "infer_ms": x["infer_ms"], "batch": x["batch"]}
    hl = {(x["site"], x["seq"]): x for x in hlabel}
    for p in picks_all:
        p.update(rec.get((p["site"], p["seq"]), {}))
        if (p["site"], p["seq"]) in hl:
            p["human_label"] = hl[(p["site"], p["seq"])]["label"]
    labeled = [p for p in picks_all if "conf" in p]

    # 1. 종단 결과
    def acc(items, key):
        return round(float(np.mean([p[key] == p["gt"] for p in items])), 4) if items else None
    a_items = [p for p in labeled if p["routed"] == "auto"]
    h_items = [p for p in labeled if p["routed"] == "human"]
    for p in labeled:
        p["final_label"] = p["teacher_pred"] if p["routed"] == "auto" else p.get("human_label")
    by_phase = {}
    for p in labeled:
        k = f"{p['kind']}:{p['severity']}"
        d = by_phase.setdefault(k, {"n": 0, "auto": 0, "teacher_correct": 0, "student_correct": 0, "final_correct": 0})
        d["n"] += 1
        d["auto"] += p["routed"] == "auto"
        d["teacher_correct"] += p["teacher_pred"] == p["gt"]
        d["student_correct"] += p["student_pred"] == p["gt"]
        d["final_correct"] += p["final_label"] == p["gt"]
    srv = {s: off["server"]["offset_ms"] - off[s]["offset_ms"] for s in ase.SITES}
    lat_auto = [((p["t_ns"] - p["select_t_ns"]) / 1e6 - srv[p["site"]]) for p in a_items]
    ann_by = {(a["run"], a["seq"]): a for a in ann}
    # 검수 대기: 작업 생성(워커 시각) → 답(봇 시각). 둘 다 서버 파드라 같은 시계다
    wait_h = []
    for p in h_items:
        a = ann_by.get((f"{rid}-{p['site']}", p["seq"]))
        if a:
            wait_h.append((a["t_ns"] - p["t_ns"]) / 1e9)
    infer = sorted({(p["infer_ms"], p["batch"], p["t_ns"]) for p in labeled})
    e2e = {"run": rid, "clock": off, "tau": TAU, "seconds_per_task": SECONDS_PER_TASK,
           "candidates": len(picks_all), "labeled": len(labeled), "auto": len(a_items), "human": len(h_items),
           "human_labels_done": len(hl), "auto_share": round(len(a_items) / len(labeled), 4) if labeled else None,
           "accuracy": {"student_on_candidates": acc(labeled, "student_pred"), "teacher_all": acc(labeled, "teacher_pred"),
                        "teacher_auto_only": acc(a_items, "teacher_pred"), "teacher_on_human_routed": acc(h_items, "teacher_pred"),
                        "human": acc(h_items, "human_label") if all("human_label" in p for p in h_items) else None,
                        "final": acc(labeled, "final_label")},
           "by_phase": by_phase,
           "latency": {"select_to_auto_label_ms": {"p50": pct(lat_auto, 50), "p99": pct(lat_auto, 99), "max": pct(lat_auto, 100)},
                       "human_wait_s": {"p50": pct(wait_h, 50), "max": pct(wait_h, 100)},
                       "teacher_batch_ms": {"p50": pct([i[0] for i in infer], 50), "p99": pct([i[0] for i in infer], 99),
                                            "batches": len(infer), "batch_p50": pct([i[1] for i in infer], 50)},
                       "camera_done_to_queue_empty_s": round(t_queue_empty - t_cam_done, 1)},
           "human_cost_s": len(h_items) * SECONDS_PER_TASK}

    # 2. TAU 격자(같은 후보, Teacher conf 로 다시 나눈다. 검수 라벨은 오라클과 같다고 둔다)
    grid = []
    for t in TAUS:
        auto_t = [p for p in labeled if p["conf"] >= t]
        hum = len(labeled) - len(auto_t)
        correct = sum(p["teacher_pred"] == p["gt"] for p in auto_t) + hum
        grid.append({"tau": t, "human": hum, "human_share": round(hum / len(labeled), 4), "auto_accuracy": acc(auto_t, "teacher_pred"),
                     "label_accuracy": round(correct / len(labeled), 4), "human_cost_s": hum * SECONDS_PER_TASK})

    # 3. 라벨 출처별 재학습
    s3 = ase.s3_client()
    def items(label_fn):
        return [{**{k: p[k] for k in ("site", "idx", "kind", "severity", "seed", "seq")}, "label": int(label_fn(p))} for p in labeled]
    variants_items = {
        "teacher_all": items(lambda p: p["teacher_pred"]),
        "pipeline": items(lambda p: p["final_label"]),
        "tau99": items(lambda p: p["teacher_pred"] if p["conf"] >= 0.99 else p["gt"]),
        "oracle": items(lambda p: p["gt"]),
    }
    human_n = {"teacher_all": 0, "pipeline": len(h_items), "tau99": sum(p["conf"] < 0.99 for p in labeled), "oracle": len(labeled)}
    noise_n = {v: sum(it["label"] != p["gt"] for it, p in zip(its, labeled)) for v, its in variants_items.items()}
    variants = {"none": None}
    for v, its in variants_items.items():
        key = f"eurosat/picks/{rid}/{v}.json"
        s3.put_object(Bucket="datasets", Key=key, Body=json.dumps({"run": rid, "variant": v, "items": its}).encode())
        variants[v] = key
    runs_g, wall = ge.run_job(f"gain-{rid}", variants, f"ch12-{rid}")
    agg = ge.aggregate(runs_g)
    for v in variants_items:
        agg[v]["human_labels"] = human_n[v]
        agg[v]["wrong_labels"] = noise_n[v]
        if human_n[v]:
            agg[v]["gain_per_human_label_vs_teacher_all_pt"] = round(
                (agg[v]["mCA"]["mean"] - agg["teacher_all"]["mCA"]["mean"]) / human_n[v] * 100, 4)
    res = json.loads(OUT.read_text()) if OUT.exists() else {}
    res.setdefault("runs", []).append({"e2e": e2e, "tau_grid": grid,
                                       "gain": {"job_wall_s": round(wall, 1), "aggregate": agg, "runs": runs_g}})
    res["path"] = ("엣지 al-select(hybrid) → Kafka vision-candidates → hitl/autolabel(Teacher Triton GPU, conf ≥ TAU 자동) → "
                   "Label Studio(검수 봇) → vision-labeled")
    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print(json.dumps({"e2e": {k: e2e[k] for k in ("candidates", "auto", "human", "accuracy", "latency")}, "grid": grid,
                      "agg": {k: {kk: vv for kk, vv in v.items()} for k, v in agg.items()}}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
