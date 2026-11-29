"""15장 합성 과제 생성기 — 정답을 결정적으로 검증할 수 있는 과제 세 종류를 만든다.

종류
  extract   정비 기록 문장에서 필드 다섯 개를 JSON 으로 뽑는다(구조화 추출)
  convert   값 하나를 다른 단위로 바꾼다(단위 변환)
  toolcall  자연어 요청을 도구 호출 {name, arguments} 로 바꾼다(도구 호출 인자)

후보 답(candidate)도 여기서 만든다. 엣지 SLM 의 실제 출력 대신 정답에 오류를 주입해
오류 종류(err)를 아는 후보를 만든다. 그래야 L0·L1 이 무엇을 잡고 무엇을 놓치는지 셀 수 있다.
  none      정답 그대로(표기만 조금 흔든다)
  format    JSON 이 깨졌다
  schema    필드 누락·형 오류
  rule      단위·열거값·범위 같은 규칙 위반(L0 가 잡아야 한다)
  semantic  형식·규칙은 맞지만 값이 틀렸다(입력에 있는 다른 값으로 바꿨다. L0 는 대부분 못 잡는다)

모든 난수는 random.Random(seed) 하나에서 나온다. 같은 시드면 같은 과제·후보가 나온다.
표준 라이브러리만 쓴다(엣지·중앙·Mac 어디서나 돈다).
"""
from __future__ import annotations

import json
import random
from dataclasses import asdict, dataclass, field

# ── 단위 표. 값 = 기준 단위로 바꾸는 배율. 온도만 따로 다룬다 ─────────────
UNITS: dict[str, dict[str, float]] = {
    "length": {"mm": 1e-3, "cm": 1e-2, "m": 1.0, "km": 1e3, "in": 0.0254, "ft": 0.3048},
    "mass": {"g": 1e-3, "kg": 1.0, "t": 1e3, "lb": 0.45359237},
    "pressure": {"Pa": 1.0, "kPa": 1e3, "MPa": 1e6, "bar": 1e5, "psi": 6894.757293168},
    "energy": {"J": 1.0, "kJ": 1e3, "Wh": 3600.0, "kWh": 3.6e6},
    "flow": {"L/min": 1.0 / 60000, "m3/h": 1.0 / 3600, "L/s": 1e-3},
    "temperature": {"C": 0, "F": 0, "K": 0},
}
UNIT_DIM = {u: d for d, us in UNITS.items() for u in us}


def convert(value: float, src: str, dst: str) -> float:
    """단위 변환 도구. L0 검증기도 이 함수로 정답을 다시 계산한다."""
    if UNIT_DIM[src] != UNIT_DIM[dst]:
        raise ValueError(f"차원이 다르다: {src} → {dst}")
    if UNIT_DIM[src] == "temperature":
        c = {"C": value, "F": (value - 32) * 5 / 9, "K": value - 273.15}[src]
        return {"C": c, "F": c * 9 / 5 + 32, "K": c + 273.15}[dst]
    return value * UNITS[UNIT_DIM[src]][src] / UNITS[UNIT_DIM[dst]][dst]


# ── 도구 명세. L0 는 이 명세로 인자를 검사한다 ─────────────────────────────
METRICS = {"temp": ("C", -40.0, 150.0), "vibration": ("mm/s", 0.0, 50.0),
           "pressure": ("bar", 0.0, 40.0), "current": ("A", 0.0, 200.0)}
TOOLS = {
    "set_threshold": {
        "required": {"sensor_id": "str", "metric": "enum:metric", "value": "num", "unit": "str"},
        "desc": "센서 지표의 경보 임계값을 바꾼다. unit 은 지표의 기본 단위여야 한다",
    },
    "schedule_maintenance": {
        "required": {"equipment_id": "str", "date": "date", "priority": "enum:priority"},
        "desc": "설비 정비를 예약한다. priority 는 low·normal·high·urgent",
    },
    "query_metrics": {
        "required": {"site": "enum:site", "metric": "enum:metric", "window_min": "int"},
        "desc": "사이트의 지표를 최근 window_min 분(1~1440) 동안 조회한다",
    },
}
ENUMS = {"metric": list(METRICS), "priority": ["low", "normal", "high", "urgent"],
         "site": ["site-a", "site-b"], "severity": ["minor", "major", "critical"]}
SEVERITY_KO = {"minor": "경미", "major": "중대", "critical": "치명"}
PRIORITY_KO = {"low": "낮음", "normal": "보통", "high": "높음", "urgent": "긴급"}
METRIC_KO = {"temp": "온도", "vibration": "진동", "pressure": "압력", "current": "전류"}

EXTRACT_FIELDS = {"equipment_id": "str", "site": "enum:site", "date": "date",
                  "severity": "enum:severity", "temp_c": "num"}


@dataclass
class Task:
    id: str
    kind: str
    instruction: str          # 모델(엣지 SLM)에 주는 지시
    input: str                # 과제 입력 문장
    gold: dict                # 정답(검증·채점용. L1 judge 에는 기본으로 주지 않는다)
    meta: dict = field(default_factory=dict)  # 후보 오류 주입에 쓰는 보조 값(입력 속 다른 값들)

    def to_dict(self) -> dict:
        return asdict(self)


def _eq_id(rng: random.Random) -> str:
    return f"{rng.choice(['PMP', 'CMP', 'MTR', 'HXR', 'VLV'])}-{rng.randint(100, 999)}"


def _date(rng: random.Random) -> tuple[str, str]:
    y, m, d = 2026, rng.randint(1, 12), rng.randint(1, 28)
    return f"{y:04d}-{m:02d}-{d:02d}", f"{y}년 {m}월 {d}일"


def make_extract(i: int, rng: random.Random) -> Task:
    eq, other_eq = _eq_id(rng), _eq_id(rng)
    while other_eq == eq:
        other_eq = _eq_id(rng)
    site = rng.choice(ENUMS["site"])
    iso, ko = _date(rng)
    iso2, ko2 = _date(rng)
    while iso2 == iso:
        iso2, ko2 = _date(rng)
    sev = rng.choice(ENUMS["severity"])
    temp = round(rng.uniform(35, 120), 1)
    temp_other = round(temp + rng.choice([-1, 1]) * rng.uniform(5, 20), 1)
    text = (f"{ko} {site} 라인에서 {eq} 설비의 베어링 온도가 {temp}°C 까지 올라 "
            f"{SEVERITY_KO[sev]} 등급으로 기록했다. 직전 점검({ko2})에서는 {temp_other}°C 였고, "
            f"인접 설비 {other_eq} 는 정상이었다.")
    return Task(
        id=f"x{i:04d}", kind="extract",
        instruction=("다음 정비 기록에서 이번 사건의 equipment_id, site, date(YYYY-MM-DD), "
                     "severity(minor|major|critical), temp_c(숫자) 를 뽑아 JSON 객체 하나로만 답하라."),
        input=text,
        gold={"equipment_id": eq, "site": site, "date": iso, "severity": sev, "temp_c": temp},
        meta={"other_equipment_id": other_eq, "other_date": iso2, "other_temp_c": temp_other},
    )


def make_convert(i: int, rng: random.Random) -> Task:
    dim = rng.choice(list(UNITS))
    src, dst = rng.sample(list(UNITS[dim]), 2)
    value = round(rng.uniform(1, 500), rng.choice([0, 1, 2]))
    ans = convert(value, src, dst)
    return Task(
        id=f"c{i:04d}", kind="convert",
        instruction=('값을 목표 단위로 바꿔 {"value": 숫자, "unit": "목표 단위"} JSON 객체 하나로만 답하라. '
                     "값은 유효숫자 6자리 이상으로 쓴다."),
        input=f"{value} {src} 를 {dst} 로 바꿔라.",
        gold={"value": ans, "unit": dst},
        meta={"src_value": value, "src_unit": src, "dim": dim},
    )


def make_toolcall(i: int, rng: random.Random) -> Task:
    name = rng.choice(list(TOOLS))
    if name == "set_threshold":
        metric = rng.choice(list(METRICS))
        unit, lo, hi = METRICS[metric]
        sid = f"{rng.choice(ENUMS['site'])}/s{rng.randint(1, 32):02d}"
        val = round(rng.uniform(lo + (hi - lo) * 0.3, lo + (hi - lo) * 0.9), 1)
        other = f"{sid.split('/')[0]}/s{rng.randint(33, 64):02d}"
        text = f"{sid} 센서의 {METRIC_KO[metric]} 경보 임계값을 {val} {unit} 로 바꿔 줘. {other} 는 그대로 둬."
        args = {"sensor_id": sid, "metric": metric, "value": val, "unit": unit}
        meta = {"other_sensor_id": other}
    elif name == "schedule_maintenance":
        eq = _eq_id(rng)
        iso, ko = _date(rng)
        pr = rng.choice(ENUMS["priority"])
        alt = rng.choice([p for p in ENUMS["priority"] if p != pr])
        text = f"{eq} 정비를 {ko} 로 잡아 줘. 우선순위는 {PRIORITY_KO[pr]}이야(지난번엔 {PRIORITY_KO[alt]}였어)."
        args = {"equipment_id": eq, "date": iso, "priority": pr}
        meta = {"other_priority": alt}
    else:
        site = rng.choice(ENUMS["site"])
        metric = rng.choice(list(METRICS))
        hours = rng.choice([1, 2, 3, 6, 12])
        text = f"{site} 의 {METRIC_KO[metric]} 지표를 최근 {hours}시간 동안 보여 줘."
        args = {"site": site, "metric": metric, "window_min": hours * 60}
        meta = {"hours": hours}
    spec = "\n".join(f"- {n}({', '.join(t['required'])}): {t['desc']}" for n, t in TOOLS.items())
    return Task(
        id=f"t{i:04d}", kind="toolcall",
        instruction=("다음 도구 중 하나를 골라 요청을 처리하는 호출을 "
                     '{"name": 도구 이름, "arguments": {...}} JSON 객체 하나로만 답하라.\n' + spec),
        input=text,
        gold={"name": name, "arguments": args},
        meta=meta,
    )


MAKERS = {"extract": make_extract, "convert": make_convert, "toolcall": make_toolcall}


def generate(n: int, seed: int = 0, kinds: tuple[str, ...] = ("extract", "convert", "toolcall")) -> list[Task]:
    """과제 n 건을 종류별로 돌아가며 만든다."""
    rng = random.Random(seed)
    return [MAKERS[kinds[i % len(kinds)]](i, rng) for i in range(n)]


# ── 후보 답 만들기(오류 주입) ──────────────────────────────────────────────
ERR_MIX = {"none": 0.40, "format": 0.07, "schema": 0.08, "rule": 0.15, "semantic": 0.30}


def _semantic(t: Task, rng: random.Random) -> dict:
    g = json.loads(json.dumps(t.gold))
    m = t.meta
    if t.kind == "extract":
        k = rng.choice(["equipment_id", "date", "temp_c", "severity"])
        if k == "severity":
            g[k] = rng.choice([s for s in ENUMS["severity"] if s != g[k]])
        else:
            g[k] = m[f"other_{k}"]
    elif t.kind == "convert":
        # 형식·단위는 맞고 값만 틀린 답. L0 는 다시 계산해 잡는다(이 종류는 L0 가 완전 검증기다)
        g["value"] = g["value"] * rng.choice([1.1, 0.9, 10.0, 0.1])
    else:
        a = g["arguments"]
        if g["name"] == "set_threshold":
            a["sensor_id"] = m["other_sensor_id"]
        elif g["name"] == "schedule_maintenance":
            a["priority"] = m["other_priority"]
        else:
            a["window_min"] = m["hours"]  # 시간을 분으로 안 바꿨다(1~1440 범위 안이라 규칙은 통과)
    return g


def _rule(t: Task, rng: random.Random) -> dict:
    g = json.loads(json.dumps(t.gold))
    if t.kind == "extract":
        k = rng.choice(["site", "severity", "date"])
        g[k] = {"site": "site-c", "severity": SEVERITY_KO[g["severity"]],
                "date": g["date"].replace("-", "/")}[k]
    elif t.kind == "convert":
        dim = UNIT_DIM[g["unit"]]
        g["unit"] = rng.choice([u for u in UNITS[dim] if u != g["unit"]])
    else:
        a = g["arguments"]
        if g["name"] == "set_threshold":
            if rng.random() < 0.5:
                a["unit"] = {"C": "F", "mm/s": "in/s", "bar": "psi", "A": "mA"}[a["unit"]]
            else:
                a["value"] = METRICS[a["metric"]][2] * 3
        elif g["name"] == "schedule_maintenance":
            a["priority"] = PRIORITY_KO[a["priority"]]
        else:
            a["window_min"] = 2000 + a["window_min"] * 10
    return g


def _schema(t: Task, rng: random.Random) -> dict:
    g = json.loads(json.dumps(t.gold))
    target = g["arguments"] if t.kind == "toolcall" else g
    k = rng.choice(list(target))
    if rng.random() < 0.5:
        target.pop(k)
    else:
        v = target[k]
        target[k] = str(v) if isinstance(v, (int, float)) else [v]
    return g


def _jitter(g: dict, rng: random.Random) -> str:
    """정답을 표기만 흔든다(공백·키 순서·코드 펜스)."""
    if rng.random() < 0.5:
        g = dict(reversed(list(g.items())))
    s = json.dumps(g, ensure_ascii=False, indent=rng.choice([None, 2]))
    if rng.random() < 0.15:
        s = f"```json\n{s}\n```"
    return s


def make_candidate(t: Task, rng: random.Random, err: str | None = None) -> dict:
    """후보 답 하나. 반환: {task_id, err, text}"""
    if err is None:
        err = rng.choices(list(ERR_MIX), weights=list(ERR_MIX.values()))[0]
    if err == "none":
        text = _jitter(t.gold, rng)
    elif err == "format":
        s = json.dumps(t.gold, ensure_ascii=False)
        text = rng.choice([s[:-1], s.replace('"', "'"), "답: " + s.replace("{", "", 1)])
    else:
        g = {"schema": _schema, "rule": _rule, "semantic": _semantic}[err](t, rng)
        text = _jitter(g, rng)
    return {"task_id": t.id, "err": err, "text": text}


def is_correct(t: Task | dict, text: str) -> bool:
    """정답 대조(채점용 기준선). 검증 계단은 이 함수를 쓰지 않는다.
    JSON 하나를 파싱해 정답과 비교한다. 수치는 상대 오차 1e-3, 코드 펜스는 벗긴다."""
    import math
    import re
    t = t if isinstance(t, dict) else t.to_dict()
    m = re.match(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", text, re.S)
    try:
        obj = json.loads(m.group(1) if m else text.strip())
    except json.JSONDecodeError:
        return False

    def same(a, b) -> bool:
        if isinstance(b, dict):
            return isinstance(a, dict) and set(a) == set(b) and all(same(a[k], b[k]) for k in b)
        if isinstance(b, (int, float)) and not isinstance(b, bool):
            return (isinstance(a, (int, float)) and not isinstance(a, bool)
                    and math.isclose(a, b, rel_tol=1e-3, abs_tol=1e-9))
        return a == b and type(a) is type(b)
    return same(obj, t["gold"])


def generate_with_candidates(n: int, seed: int = 0) -> list[tuple[Task, dict]]:
    tasks = generate(n, seed)
    rng = random.Random(seed + 1_000_003)
    return [(t, make_candidate(t, rng)) for t in tasks]


if __name__ == "__main__":
    import sys
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 6
    for t, c in generate_with_candidates(n, seed=int(sys.argv[2]) if len(sys.argv) > 2 else 0):
        print(json.dumps({"task": t.to_dict(), "candidate": c}, ensure_ascii=False))
