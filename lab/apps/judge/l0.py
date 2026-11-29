"""L0 규칙·도구 검증기 — 엣지에서 동기로 도는 첫 계단.

정답(gold)을 보지 않는다. 과제 입력과 도구 명세만으로 판정한다.
  1) 파싱      JSON 객체 하나인가(```json 펜스는 벗겨 준다)
  2) 스키마    필수 필드·형(str·num·int·date·enum)
  3) 규칙      열거값, 범위, 지표별 기본 단위, 날짜 형식
  4) 근거      문자열 값이 입력 문장에 실제로 있는가(extract·toolcall)
  5) 도구      단위 변환은 변환 도구로 다시 계산해 맞춰 본다(convert)
CPU·표준 라이브러리만 쓰고 후보 하나에 수십 µs 다.

반환: {"verdict": "pass"|"fail", "code": 첫 실패 검사 이름 또는 "ok", "checks": [...]}
"""
from __future__ import annotations

import json
import math
import re
import sys
from pathlib import Path

try:
    import tasks as T
except ImportError:  # Mac 저장소에서 바로 돌릴 때
    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "code" / "ch15"))
    import tasks as T

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
KO_DATE_RE = re.compile(r"(\d{4})년 (\d{1,2})월 (\d{1,2})일")
FENCE_RE = re.compile(r"^\s*```(?:json)?\s*(.*?)\s*```\s*$", re.S)
REL_TOL = 1e-3


class Fail(Exception):
    def __init__(self, code: str, detail: str):
        super().__init__(detail)
        self.code, self.detail = code, detail


def _parse(text: str) -> dict:
    m = FENCE_RE.match(text)
    s = m.group(1) if m else text.strip()
    try:
        obj = json.loads(s)
    except json.JSONDecodeError as e:
        raise Fail("parse", f"JSON 아님: {e.msg}")
    if not isinstance(obj, dict):
        raise Fail("parse", "JSON 객체가 아님")
    return obj


def _type_ok(v, t: str) -> bool:
    if t == "str":
        return isinstance(v, str) and v != ""
    if t == "num":
        return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
    if t == "int":
        return isinstance(v, int) and not isinstance(v, bool)
    if t == "date":
        return isinstance(v, str)
    if t.startswith("enum:"):
        return isinstance(v, str)
    return False


def _schema(obj: dict, fields: dict[str, str], where: str) -> None:
    for k, t in fields.items():
        if k not in obj:
            raise Fail("schema", f"{where}{k} 없음")
        if not _type_ok(obj[k], t):
            raise Fail("schema", f"{where}{k} 형 오류({t})")
    extra = set(obj) - set(fields)
    if extra:
        raise Fail("schema", f"{where}모르는 필드 {sorted(extra)}")


def _rules(obj: dict, fields: dict[str, str], where: str) -> None:
    for k, t in fields.items():
        v = obj[k]
        if t.startswith("enum:") and v not in T.ENUMS[t[5:]]:
            raise Fail("rule", f"{where}{k}={v!r} 허용값 아님")
        if t == "date" and not DATE_RE.match(v):
            raise Fail("rule", f"{where}{k}={v!r} YYYY-MM-DD 아님")


def _input_dates(text: str) -> set[str]:
    return {f"{int(y):04d}-{int(m):02d}-{int(d):02d}" for y, m, d in KO_DATE_RE.findall(text)}


def _grounded(v, text: str) -> bool:
    if isinstance(v, str):
        return v in text
    return any(math.isclose(v, float(x), rel_tol=1e-9) for x in re.findall(r"-?\d+(?:\.\d+)?", text))


def check_extract(task: dict, obj: dict) -> list[str]:
    _schema(obj, T.EXTRACT_FIELDS, "")
    _rules(obj, T.EXTRACT_FIELDS, "")
    text, done = task["input"], []
    for k in ("equipment_id", "site", "temp_c"):
        if not _grounded(obj[k], text):
            raise Fail("grounding", f"{k}={obj[k]!r} 입력에 없음")
    if obj["date"] not in _input_dates(text):
        raise Fail("grounding", f"date={obj['date']} 입력 날짜가 아님")
    if T.SEVERITY_KO[obj["severity"]] not in text:
        raise Fail("grounding", f"severity={obj['severity']} 입력 등급과 다름")
    done.append("grounding")
    return done


def check_convert(task: dict, obj: dict) -> list[str]:
    _schema(obj, {"value": "num", "unit": "str"}, "")
    m = re.match(r"^(-?\d+(?:\.\d+)?) (\S+) 를 (\S+) 로 바꿔라\.$", task["input"])
    src_v, src_u, dst_u = float(m.group(1)), m.group(2), m.group(3)
    if obj["unit"] != dst_u:
        raise Fail("rule", f"unit={obj['unit']!r} 목표 단위 {dst_u} 아님")
    want = T.convert(src_v, src_u, dst_u)
    if not math.isclose(obj["value"], want, rel_tol=REL_TOL, abs_tol=1e-9):
        raise Fail("tool", f"value={obj['value']} 변환 도구 값 {want:.6g} 와 다름")
    return ["tool"]


def check_toolcall(task: dict, obj: dict) -> list[str]:
    if set(obj) != {"name", "arguments"} or not isinstance(obj.get("arguments"), dict):
        raise Fail("schema", "name·arguments 두 필드가 아님")
    name = obj["name"]
    if name not in T.TOOLS:
        raise Fail("rule", f"모르는 도구 {name!r}")
    fields = T.TOOLS[name]["required"]
    a = obj["arguments"]
    _schema(a, fields, "arguments.")
    _rules(a, fields, "arguments.")
    text = task["input"]
    if name == "set_threshold":
        unit, lo, hi = T.METRICS[a["metric"]]
        if a["unit"] != unit:
            raise Fail("rule", f"unit={a['unit']!r} {a['metric']} 기본 단위 {unit} 아님")
        if not lo <= a["value"] <= hi:
            raise Fail("rule", f"value={a['value']} 범위 [{lo}, {hi}] 밖")
        if not _grounded(a["sensor_id"], text) or not _grounded(a["value"], text):
            raise Fail("grounding", "sensor_id·value 가 입력에 없음")
    elif name == "schedule_maintenance":
        if a["date"] not in _input_dates(text) or not _grounded(a["equipment_id"], text):
            raise Fail("grounding", "equipment_id·date 가 입력에 없음")
    else:
        if not 1 <= a["window_min"] <= 1440:
            raise Fail("rule", f"window_min={a['window_min']} 범위 [1, 1440] 밖")
        if not _grounded(a["site"], text):
            raise Fail("grounding", "site 가 입력에 없음")
    return ["rule", "grounding"]


CHECKERS = {"extract": check_extract, "convert": check_convert, "toolcall": check_toolcall}


def check(task: dict, text: str) -> dict:
    """task 는 tasks.Task.to_dict() 형태(gold 는 쓰지 않는다)."""
    passed = ["parse"]
    try:
        obj = _parse(text)
        passed += ["schema"] + CHECKERS[task["kind"]](task, obj)
    except Fail as f:
        return {"verdict": "fail", "code": f.code, "detail": f.detail, "passed": passed}
    return {"verdict": "pass", "code": "ok", "detail": "", "passed": passed}


if __name__ == "__main__":
    # 자체 점검: 오류 종류별로 L0 판정이 어떻게 갈리는지 센다
    from collections import Counter
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 300
    tab = Counter()
    for t, c in T.generate_with_candidates(n, seed=0):
        r = check(t.to_dict(), c["text"])
        tab[(t.kind, c["err"], r["verdict"])] += 1
        if c["err"] == "none" and r["verdict"] == "fail":
            print("정답을 떨어뜨림:", t.id, r, c["text"])
    for k in sorted(tab):
        print(*k, tab[k])
