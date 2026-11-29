"""17장 학습 없는 RL — 그룹 롤아웃을 비교해 경험 규칙을 증류한다(Training-Free GRPO 계열, 가중치는 고정).

한 epoch(학습 과제 TRAIN 건, BATCH 건씩)
  1. 롤아웃: 과제마다 SLM(vllm-slm)으로 G 개 답을 뽑는다(temperature 0.8). 프롬프트에는 지금의 경험 규칙집 E 를 싣는다
  2. 보상: 검증 계단(L0 → L1, 정답을 보지 않는다) 통과 1, 아니면 0. 정답 대조는 측정에만 쓴다
  3. 의미 이점(semantic advantage): 한 그룹 안에 통과·탈락이 섞인 과제만 골라, 추출자(judge 모델)에게 두 쪽을 보여 주고
     "무엇이 통과를 갈랐나"를 일반 규칙 한 줄로 묻는다
  4. 갱신: 종류마다 지금 조언 목록과 배치의 후보 규칙을 정리자(judge 모델)에게 주고 합친 목록(최대 MAX_RULES)을 받는다
     (처음에는 ADD/MODIFY/DELETE 연산 JSON 을 받았는데, 정리자가 편집 지침 자체를 규칙으로 넣었다. 목록을 다시 쓰게 바꿨다)
평가: 시험 과제(TEST 건, 다른 시드, temperature 0)를 none · rules · memory(16장 스냅샷, k=3) · memory+rules 로 푼다
  epoch 0(빈 E)과 각 epoch 뒤 E 로 잰다
결과: S3 없이 RESULT 한 줄(규칙집 판본 전부 포함). 운영 경로(CronWorkflow·OCI)는 experience_flow.py
  python grpo_free.py --train 60 --test 300 --epochs 3 --group 4 --seeds 0 1 2
"""
from __future__ import annotations

import argparse
import json
import math
import os
import random
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import l1
import memory_eval as M
import tasks as T

KINDS = ("extract", "convert", "toolcall")
MAX_RULES = int(os.environ.get("MAX_RULES", "6"))
SNAPSHOT = os.environ.get("MEMORY_COLLECTION", "fewshot-critique-s0")


def rules_text(E: dict, kind: str) -> str:
    rs = E.get("common", []) + E.get(kind, [])
    return "\n".join(f"- {r}" for r in rs)


def slm(task: dict, E: dict, exs: list[dict], temperature: float) -> str:
    ex = "\n\n".join(M.example_block(e) for e in exs)
    rt = rules_text(E, task["kind"])
    user = (task["instruction"] + (f"\n\n[경험 규칙]\n{rt}" if rt else "") + (f"\n\n아래 예시를 참고하라.\n\n{ex}" if exs else "")
            + f"\n\n[입력]\n{task['input']}\n[답]")
    body = {"model": "slm", "messages": [{"role": "user", "content": user}], "temperature": temperature, "max_tokens": 256,
            "chat_template_kwargs": {"enable_thinking": False}}
    if temperature > 0:
        body["seed"] = random.randint(0, 2**31 - 1)
    req = urllib.request.Request(M.SLM_URL, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    for i in range(3):
        try:
            with urllib.request.urlopen(req, timeout=180) as r:
                return json.load(r)["choices"][0]["message"]["content"]
        except Exception:  # noqa: BLE001
            if i == 2:
                raise
            time.sleep(2)


def judge_json(prompt: str, schema: dict, max_tokens: int = 600) -> dict:
    body = {"model": l1.JUDGE_MODEL, "messages": [{"role": "user", "content": prompt}], "temperature": 0, "max_tokens": max_tokens,
            "response_format": {"type": "json_schema", "json_schema": {"name": "out", "schema": schema, "strict": True}},
            "chat_template_kwargs": {"enable_thinking": False}}
    req = urllib.request.Request(l1.JUDGE_URL, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=300) as r:
        return json.loads(json.load(r)["choices"][0]["message"]["content"])


RULE_SCHEMA = {"type": "object", "properties": {"rule": {"type": "string", "maxLength": 200}}, "required": ["rule"],
               "additionalProperties": False}
LIST_SCHEMA = {"type": "object", "properties": {"rules": {"type": "array", "maxItems": MAX_RULES,
                                                        "items": {"type": "string", "maxLength": 200}}},
               "required": ["rules"], "additionalProperties": False}
KIND_KO = {"extract": "정비 기록 필드 추출", "convert": "단위 변환", "toolcall": "도구 호출 인자 만들기"}


def extract_rule(task: dict, good: list[str], bad: list[tuple[str, str]]) -> str:
    bad_txt = "\n".join(f"- 답: {b}\n  검증: {w}" for b, w in bad[:2])
    p = (f"[과제 지시]\n{task['instruction']}\n\n[입력]\n{task['input']}\n\n[검증을 통과한 답]\n{good[0]}\n\n[떨어진 답과 이유]\n{bad_txt}\n\n"
         "두 쪽을 비교해, 같은 종류의 다른 과제에도 쓸 수 있는 일반 규칙 한 줄을 써라. 이 과제의 구체적인 값(설비 번호, 날짜, 숫자)은 넣지 마라.")
    return judge_json(p, RULE_SCHEMA, 200)["rule"]


def consolidate(E: dict, cands: list[tuple[str, str]]) -> tuple[dict, dict]:
    """종류마다: 지금 조언 목록 + 후보 → 고친 목록(최대 MAX_RULES). 연산 수는 전후 목록을 비교해 센다."""
    E2 = {k: list(E.get(k, [])) for k in ("common", *KINDS)}
    ops = {"ADD": 0, "MODIFY": 0, "DELETE": 0}
    for kind in KINDS:
        new = [r for k, r in cands if k == kind]
        if not new:
            continue
        cur = "\n".join(f"- {r}" for r in E2[kind]) or "(비어 있음)"
        cand = "\n".join(f"- {r}" for r in new)
        p = (f"아래는 '{KIND_KO[kind]}' 과제를 푸는 작은 언어 모델에게 프롬프트로 함께 주는 조언 목록이다.\n\n"
             f"[지금 조언]\n{cur}\n\n[새로 나온 조언 후보(검증을 통과한 답과 떨어진 답을 비교해 얻었다)]\n{cand}\n\n"
             f"두 목록을 합쳐 최대 {MAX_RULES}개의 조언으로 다시 써라. 과제를 푸는 방법에 관한 조언만 남긴다. "
             "같은 뜻은 하나로 합치고, 구체적인 설비 번호·날짜·숫자는 넣지 않는다. 중요한 것부터 쓴다.")
        out = [r.strip() for r in judge_json(p, LIST_SCHEMA, 1200)["rules"] if r.strip()][:MAX_RULES]
        old = set(E2[kind])
        kept = sum(1 for r in out if r in old)
        ops["DELETE"] += max(0, len(old) - kept - max(0, len(out) - kept - len(new)))
        ops["ADD"] += sum(1 for r in out if r not in old)
        E2[kind] = out
    return E2, ops


def evaluate(tests: list[dict], E: dict, mem: M.Memory | None, workers: int) -> dict:
    def one(t):
        exs = mem.search(t["kind"], t["input"], 3) if mem else []
        return t["kind"], T.is_correct(t, slm(t, E, exs, 0.0))
    with ThreadPoolExecutor(workers) as ex:
        out = list(ex.map(one, tests))
    return {"acc": round(sum(c for _, c in out) / len(out), 4),
            **{k: round(sum(c for kk, c in out if kk == k) / max(1, sum(1 for kk, _ in out if kk == k)), 4) for k in KINDS}}


class Snap:
    """16장 스냅샷 컬렉션을 읽기만 한다(새로 만들지 않는다)."""

    def __init__(self, name: str) -> None:
        self.name = name

    search = M.Memory.search


def run(seed: int, a) -> dict:
    random.seed(seed)
    train = [t.to_dict() for t in T.generate(a.train, 100 + seed)]
    tests = [t.to_dict() for t in T.generate(a.test, 200)]
    mem = Snap(SNAPSHOT)
    E: dict = {k: [] for k in ("common", *KINDS)}
    hist = [{"epoch": 0, "rules": E, "eval": {c: evaluate(tests, E if "rules" in c else {}, mem if "memory" in c else None, a.workers)
                                               for c in ("none", "memory")}}]
    hist[0]["eval"]["rules"], hist[0]["eval"]["memory+rules"] = hist[0]["eval"]["none"], hist[0]["eval"]["memory"]
    for ep in range(1, a.epochs + 1):
        stats = {"groups": 0, "mixed": 0, "reward_mean": 0.0, "correct_mean": 0.0, "candidates": 0,
                 "rules_added": 0, "rules_dropped": 0}
        rewards, corrects = [], []
        for b0 in range(0, len(train), a.batch):
            batch = train[b0:b0 + a.batch]

            def roll(t):
                outs = []
                for _ in range(a.group):
                    txt = slm(t, E, [], 0.8)
                    v = M.verify(t, txt)
                    outs.append((txt, v["pass"], v["why"], T.is_correct(t, txt)))
                return t, outs
            with ThreadPoolExecutor(a.workers) as ex:
                groups = list(ex.map(roll, batch))
            cands = []
            for t, outs in groups:
                stats["groups"] += 1
                rewards += [o[1] for o in outs]; corrects += [o[3] for o in outs]
                good = [o[0] for o in outs if o[1]]
                bad = [(o[0], o[2]) for o in outs if not o[1]]
                if good and bad:
                    stats["mixed"] += 1
                    cands.append((t["kind"], extract_rule(t, good, bad)))
            stats["candidates"] += len(cands)
            if cands:
                E, ops = consolidate(E, cands)
                stats["rules_added"] += ops["ADD"]
                stats["rules_dropped"] += ops["DELETE"]
        stats["reward_mean"] = round(sum(rewards) / len(rewards), 4)
        stats["correct_mean"] = round(sum(corrects) / len(corrects), 4)
        ev = {c: evaluate(tests, E if "rules" in c else {}, mem if "memory" in c else None, a.workers)
              for c in ("none", "rules", "memory", "memory+rules")} if ep == a.epochs or a.eval_every else None
        hist.append({"epoch": ep, "rules": E, "train": stats, "eval": ev})
        print("EPOCH " + json.dumps({"seed": seed, "epoch": ep, "train": stats,
                                     "eval": {k: v["acc"] for k, v in ev.items()} if ev else None,
                                     "n_rules": sum(len(v) for v in E.values())}, ensure_ascii=False), flush=True)
    return {"seed": seed, "history": hist}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--train", type=int, default=60)
    ap.add_argument("--test", type=int, default=300)
    ap.add_argument("--epochs", type=int, default=3)
    ap.add_argument("--batch", type=int, default=20)
    ap.add_argument("--group", type=int, default=4)
    ap.add_argument("--seeds", nargs="*", type=int, default=[0, 1, 2])
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--eval-every", action="store_true")
    a = ap.parse_args()
    t0 = time.time()
    with ThreadPoolExecutor(len(a.seeds)) as ex:
        runs = list(ex.map(lambda s: run(s, a), a.seeds))
    last = [r["history"][-1]["eval"] for r in runs]
    first = [r["history"][0]["eval"] for r in runs]
    summ = {}
    for c in ("none", "rules", "memory", "memory+rules"):
        for tag, src in (("epoch0", first), ("final", last)):
            xs = [e[c]["acc"] for e in src]
            m = sum(xs) / len(xs)
            summ[f"{c}@{tag}"] = {"acc": round(m, 4), "sd": round(math.sqrt(sum((x - m) ** 2 for x in xs) / len(xs)), 4),
                                  **{k: round(sum(e[c][k] for e in src) / len(src), 4) for k in KINDS}}
    print("RESULT " + json.dumps({"args": vars(a), "wall_s": round(time.time() - t0, 1), "summary": summ, "runs": runs},
                                 ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
