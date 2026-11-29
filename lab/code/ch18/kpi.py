"""18장 KPI 표 — 장별 결과 JSON 에서 세 루프의 라벨당 이득·BWT·업링크를 한 형식으로 모은다(새로 재지 않는다).

  python lab/code/ch18/kpi.py
결과: lab/results/ch18/kpi.json
라벨당 이득의 단위는 루프마다 다르다(IoT 는 오경보율, 비전은 mCA, LLM 은 시험 정확도). 같은 열에 두되 단위를 함께 적는다
"""
import json
from pathlib import Path

R = Path(__file__).resolve().parents[2] / "results"


def j(p: str) -> dict:
    return json.loads((R / p).read_text())


def iot() -> list[dict]:
    rows = []
    for e in j("ch10/canary_e2e.json")["experiments"]:
        if e["experiment"] != "good":
            continue
        src = e["release"]["from_site"]
        s = e["sites"][src]
        a = s["alarm"]
        gain = a["after_drift_before_update"] - a["after_update"]
        labels = s["retrain"]["labels_used"]
        rows.append({"loop": "IoT", "item": f"엣지 재학습 Δ({e['sites'][src]['run']})", "labels": labels,
                     "gain_per_label": round(gain / labels, 4) if labels else None, "unit": "오경보율",
                     "bwt": e["release"]["offline_eval"]["bwt"], "uplink_bytes": s["retrain"]["bytes"],
                     "source": "ch10/canary_e2e.json"})
    return rows


def vision() -> list[dict]:
    rows = []
    g11 = j("ch11/gain_eval.json")["s11-234715"]["aggregate"]
    for k in ("random", "hybrid"):
        a = g11[k]
        rows.append({"loop": "비전", "item": f"11장 AL 선별 {k}(오라클 라벨)", "labels": a["labels"],
                     "gain_per_label": a["gain_per_label_mCA"], "unit": "mCA", "bwt": a["bwt_clean"], "source": "ch11/gain_eval.json"})
    g12 = j("ch12/hitl_e2e.json")["runs"][0]["gain"]["aggregate"]
    for k in ("teacher_all", "pipeline", "oracle"):
        a = g12[k]
        rows.append({"loop": "비전", "item": f"12장 라벨 출처 {k}", "labels": a["labels"], "human_labels": a.get("human_labels"),
                     "gain_per_label": a["gain_per_label_mCA"], "unit": "mCA", "bwt": a["bwt_clean"], "source": "ch12/hitl_e2e.json"})
    s13 = j("ch13/retrain_e2e.json")["sweep"]["summary"]
    for k in ("finetune", "replay", "joint"):
        rows.append({"loop": "비전", "item": f"13장 단계 재학습 {k}", "labels": None, "gain_per_label": None, "unit": "정확도",
                     "bwt": s13[k]["bwt"]["mean"], "final_mean": s13[k]["final_mean"], "source": "ch13/retrain_e2e.json"})
    d14 = j("ch14/distill.json")["summary"]
    rows.append({"loop": "비전", "item": "14장 증류 kd_p2(라벨 0, Teacher soft label)", "labels": 0, "gain_per_label": None,
                 "unit": "mCA", "mCA": d14["kd_p2"]["mCA"], "hard_p2_mCA": d14["hard_p2"]["mCA"], "bwt": None, "source": "ch14/distill.json"})
    return rows


def llm() -> list[dict]:
    m = j("ch16/memory_eval.json")["summary"]
    base = m["none"]["acc"]
    rows = []
    for k in ("verified", "critique", "critique_prune"):
        n = m[k]["memory_final"]
        rows.append({"loop": "LLM", "item": f"16장 메모리 {k}(사람 라벨 0, 검증 통과 사례 {round(n)}건)", "labels": 0,
                     "gain_per_item": round((m[k]["acc"] - base) / n, 6) if n else None, "unit": "정확도",
                     "acc": m[k]["acc"], "base": base, "bwt": None, "source": "ch16/memory_eval.json"})
    g = j("ch17/grpo_free_r3.json")["summary"]
    rows.append({"loop": "LLM", "item": "17장 경험 규칙집(규칙 최대 3, 사람 라벨 0)", "labels": 0, "unit": "정확도",
                 "acc": g["rules@final"]["acc"], "base": g["none@final"]["acc"],
                 "memory+rules": g["memory+rules@final"]["acc"], "bwt": None, "source": "ch17/grpo_free_r3.json"})
    e = j("ch17/experience_edge_e2e.json")
    rows.append({"loop": "LLM", "item": "17장 엣지 memory+rules(e1, site-a llama.cpp)", "labels": 0, "unit": "정확도",
                 "acc": e["good"]["summary"]["memory+rules"]["acc"], "base": e["compare_ch16_memory"]["acc"],
                 "uplink_bytes": e["good"]["summary"]["memory+rules"]["uplink_bytes_total"], "bwt": None,
                 "source": "ch17/experience_edge_e2e.json(base 는 16장 엣지 memory 단독)"})
    return rows


def main() -> None:
    out = {"note": "라벨당 이득 = (갱신 뒤 지표 개선) / 라벨 수. IoT 는 오경보율 감소, 비전은 mCA(15개 손상 평균 정확도), "
                   "LLM 루프는 사람 라벨을 쓰지 않으므로 검증 통과 사례 하나당 정확도 변화(gain_per_item)를 대신 둔다",
           "rows": iot() + vision() + llm()}
    p = R / "ch18" / "kpi.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2))
    for r in out["rows"]:
        print(r["loop"], r["item"], r.get("labels"), r.get("gain_per_label", r.get("gain_per_item")), r.get("bwt"))


if __name__ == "__main__":
    main()
