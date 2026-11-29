"""9장 보관 기간별 조인 성공률 이론값 — sensor-sim 0.3.0 설정값(지연 로그정규, 구간 길이)으로 계산한다(측정이 아니다).

  python lab/code/ch09/retention_theory.py
결과: lab/results/ch09/retention_theory.json
조인 성공 조건: 라벨 지연 + 구간 길이(초) <= 보관 기간 T. 구간 첫 행이 링 버퍼에 남아 있어야 해서다
qc 는 구간 200건(10초) 고정, maint 는 고장 길이 200~600건 균등(10~30초)
"""
import json
import math
from pathlib import Path

RATE = 20.0  # 초당 건수
QC = {"median_s": 20.0, "sigma": 0.5, "len_rows": [200]}
MAINT = {"median_s": 90.0, "sigma": 0.6, "len_rows": list(range(200, 601))}
CAP_S = 400.0
GRID = [30, 60, 120, 300, 600]


def phi(x: float) -> float:
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def p_join(spec: dict, t: float) -> float:
    ps = []
    for n in spec["len_rows"]:
        room = t - n / RATE
        if room <= 0:
            ps.append(0.0)
        elif room >= CAP_S:
            ps.append(1.0)  # 지연은 CAP_S 에서 자른다
        else:
            ps.append(phi(math.log(room / spec["median_s"]) / spec["sigma"]))
    return sum(ps) / len(ps)


def main() -> None:
    out = {"note": "설정값에서 계산한 이론값. 실측은 late_label_e2e.json", "rate_per_s": RATE, "cap_s": CAP_S,
           "qc": {**{k: v for k, v in QC.items() if k != "len_rows"}, "len_s": 10.0,
                  "p_join": {str(t): round(p_join(QC, t), 4) for t in GRID}},
           "maint": {**{k: v for k, v in MAINT.items() if k != "len_rows"}, "len_s": [10.0, 30.0],
                     "p_join": {str(t): round(p_join(MAINT, t), 4) for t in GRID}}}
    p = Path(__file__).resolve().parents[2] / "results" / "ch09" / "retention_theory.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=2))
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    main()
