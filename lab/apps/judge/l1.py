"""L1 vLLM judge — 루브릭 채점 프롬프트와 클라이언트.

중앙 vLLM(OpenAI 호환 /v1/chat/completions)에 루브릭을 주고 채점 JSON 을 받는다.
  - 기본은 정답 없이(reference-free) 채점한다. 엣지 SLM 이 만든 답에는 정답이 없어서다.
    WITH_REFERENCE=1 이면 정답을 함께 주는 대조 실험을 한다(judge 상한 확인용)
  - 출력은 vLLM 구조화 출력(response_format json_schema)으로 묶어 파싱 실패를 없앤다
  - Qwen3 의 생각 모드는 끈다(chat_template_kwargs.enable_thinking=false). 켜면 지연이 길어진다
  - temperature 0 으로 같은 입력에 같은 판정이 나오게 한다
판정 규칙: 세 기준(형식·정확성·완전성)을 1~5 로 매기고, judge 가 낸 verdict 를 그대로 쓴다.
  verdict 와 점수가 어긋나는 경우(예: 정확성 2 인데 pass)는 consistency=false 로 남겨 편향 분석에 쓴다.
표준 라이브러리만 쓴다.
"""
from __future__ import annotations

import json
import os
import time
import urllib.request

JUDGE_URL = os.environ.get("JUDGE_URL", "http://vllm-judge.train-eval.svc:8000/v1/chat/completions")
JUDGE_MODEL = os.environ.get("JUDGE_MODEL", "judge")
RUBRIC_VERSION = "r1"

SYSTEM = (
    "너는 자동화 파이프라인의 채점자다. 과제 지시와 입력을 근거로 후보 답을 엄격하게 채점한다. "
    "후보 답이 지시한 형식을 어기거나, 입력과 다른 값을 쓰거나, 필요한 값을 빠뜨리면 감점한다. "
    "후보 답의 말투·길이·자신감은 점수에 넣지 않는다. 입력에 없는 사실로 추측하지 않는다."
)

RUBRIC = {
    "common": [
        ("format", "지시한 형식(JSON 객체 하나, 필드 이름·형, 허용값, 날짜 YYYY-MM-DD 등)을 지켰는가"),
        ("correctness", "모든 값이 입력 문장과 정확히 맞는가. 입력에 다른 후보 값(직전 점검, 인접 설비, 지난번 값 등)이 있으면 이번 요청에 해당하는 값을 골랐는가"),
        ("completeness", "필요한 필드·인자를 빠짐없이 채웠고 쓸데없는 필드가 없는가"),
    ],
    "extract": "이번 사건의 설비·사이트·날짜·등급·온도를 뽑아야 한다. 직전 점검이나 인접 설비 값을 쓰면 틀린 답이다.",
    "convert": "단위 변환 결과의 수치가 맞는지 직접 계산해 확인하라. 상대 오차 0.1% 를 넘으면 틀린 답이다. 단위는 목표 단위여야 한다.",
    "toolcall": "요청을 처리하는 도구를 골랐는지, 인자 값과 단위가 요청과 도구 설명에 맞는지 본다(예: 시간 → 분 환산).",
}

SCHEMA = {
    "type": "object",
    "properties": {
        "format": {"type": "integer", "minimum": 1, "maximum": 5},
        "correctness": {"type": "integer", "minimum": 1, "maximum": 5},
        "completeness": {"type": "integer", "minimum": 1, "maximum": 5},
        "reason": {"type": "string", "maxLength": 200},
        "verdict": {"type": "string", "enum": ["pass", "fail"]},
    },
    "required": ["format", "correctness", "completeness", "reason", "verdict"],
    "additionalProperties": False,
}


def build_messages(task: dict, candidate_text: str, with_reference: bool = False) -> list[dict]:
    crit = "\n".join(f"- {k}(1~5): {d}" for k, d in RUBRIC["common"])
    ref = f"\n[참고 정답]\n{json.dumps(task['gold'], ensure_ascii=False)}\n" if with_reference else ""
    user = (
        f"[과제 지시]\n{task['instruction']}\n\n[입력]\n{task['input']}\n{ref}\n"
        f"[후보 답]\n{candidate_text}\n\n"
        f"[채점 기준]\n{crit}\n- 과제별 주의: {RUBRIC[task['kind']]}\n\n"
        "세 기준을 1~5 로 매기고, 세 기준이 모두 4 이상이면 verdict 를 pass, 아니면 fail 로 하라. "
        "reason 에는 감점 이유를 한 문장으로 쓴다. JSON 으로만 답하라."
    )
    return [{"role": "system", "content": SYSTEM}, {"role": "user", "content": user}]


def judge(task: dict, candidate_text: str, with_reference: bool | None = None,
          url: str = JUDGE_URL, model: str = JUDGE_MODEL, timeout: float = 120) -> dict:
    if with_reference is None:
        with_reference = os.environ.get("WITH_REFERENCE") == "1"
    body = {
        "model": model,
        "messages": build_messages(task, candidate_text, with_reference),
        "temperature": 0,
        "max_tokens": 256,
        "response_format": {"type": "json_schema",
                            "json_schema": {"name": "rubric_score", "schema": SCHEMA, "strict": True}},
        "chat_template_kwargs": {"enable_thinking": False},
    }
    req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.load(r)
    lat = time.perf_counter() - t0
    content = data["choices"][0]["message"]["content"]
    try:
        s = json.loads(content)
    except json.JSONDecodeError:
        return {"verdict": "error", "raw": content[:300], "latency_s": lat}
    by_score = "pass" if min(s["format"], s["correctness"], s["completeness"]) >= 4 else "fail"
    return {
        "verdict": s["verdict"],
        "scores": {k: s[k] for k in ("format", "correctness", "completeness")},
        "reason": s["reason"],
        "consistency": s["verdict"] == by_score,
        "rubric": RUBRIC_VERSION,
        "with_reference": with_reference,
        "latency_s": round(lat, 4),
        "prompt_tokens": data["usage"]["prompt_tokens"],
        "completion_tokens": data["usage"]["completion_tokens"],
    }
