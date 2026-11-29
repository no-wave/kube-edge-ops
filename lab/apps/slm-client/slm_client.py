"""엣지 SLM 시험 클라이언트(16장) — site-a 에서 llama-server(127.0.0.1:8080)로 과제를 풀고 L0 를 엣지에서 돌린다.

메모리 스냅샷(/var/lib/cl-al-ops/memory/current/memory.json, OCI 로 받은 것)에서 같은 종류 사례 top-k 를 고른다
  임베딩은 중앙 memory_eval.py 와 같은 해시 함수(문자 3-gram·단어, 512차원)라 스냅샷에는 벡터를 싣지 않는다
조건 none(k=0), memory(k=K), rules·memory+rules(17장 경험 규칙집을 프롬프트에 싣는다). CONDS 로 고르고 같은 과제를 차례로 푼다
  규칙집은 /var/lib/cl-al-ops/experience/current/experience.json(OCI 로 받은 것), 프롬프트 형식은 중앙 grpo_free.py 와 같다
과제마다 TASK 한 줄(정답 대조 correct 는 측정용, L0 판정, 지연, 토큰, L1 로 올릴 요청 본문 크기), 끝에 RESULT 한 줄
"""
import json
import math
import os
import time
import urllib.request

import l0
import tasks as T
from memory_eval import embed, example_block

URL = os.environ.get("SLM_URL", "http://127.0.0.1:8080/v1/chat/completions")
SNAP = os.environ.get("SNAPSHOT", "/var/lib/cl-al-ops/memory/current/memory.json")
N, SEED, K = int(os.environ.get("N", "60")), int(os.environ.get("SEED", "7")), int(os.environ.get("K", "3"))
CONDS = os.environ.get("CONDS", "none,memory").split(",")
EXP = os.environ.get("EXPERIENCE", "/var/lib/cl-al-ops/experience/current/experience.json")


def load_rules() -> tuple[dict, dict]:
    if not any("rules" in c for c in CONDS):
        return {}, {}
    e = json.load(open(EXP))
    return e["rules"], {k: e.get(k) for k in ("version", "parent", "gate")}


def rules_text(E: dict, kind: str) -> str:
    return "\n".join(f"- {r}" for r in E.get("common", []) + E.get(kind, []))


def load_memory() -> dict[str, list[tuple[list[float], dict]]]:
    mem: dict[str, list] = {}
    for it in json.load(open(SNAP))["items"]:
        mem.setdefault(it["kind"], []).append((embed(it["input"]), it))
    return mem


def topk(mem, kind: str, text: str, k: int) -> list[dict]:
    q = embed(text)
    sc = sorted(((sum(a * b for a, b in zip(q, v)), it) for v, it in mem.get(kind, [])), key=lambda x: -x[0])
    return [it for _, it in sc[:k]]


def solve(task: dict, exs: list[dict], E: dict) -> tuple[str, dict, float]:
    ex = "\n\n".join(example_block(e) for e in exs)
    rt = rules_text(E, task["kind"])
    user = task["instruction"] + (f"\n\n[경험 규칙]\n{rt}" if rt else "") + (f"\n\n아래 예시를 참고하라.\n\n{ex}" if exs else "") + f"\n\n[입력]\n{task['input']}\n[답]"
    body = {"model": "slm", "messages": [{"role": "user", "content": user}], "temperature": 0, "max_tokens": 256,
            "chat_template_kwargs": {"enable_thinking": False}}
    req = urllib.request.Request(URL, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=600) as r:
        d = json.load(r)
    return d["choices"][0]["message"]["content"], d, time.perf_counter() - t0


def main() -> None:
    t_load = time.perf_counter()
    mem = load_memory()
    snap_meta = json.load(open(SNAP)).get("meta", {})
    rules, exp_meta = load_rules()
    load_s = time.perf_counter() - t_load
    tasks = [t.to_dict() for t in T.generate(N, SEED)]
    rows = []
    for cond in CONDS:
        k = K if "memory" in cond else 0
        for t in tasks:
            t1 = time.perf_counter()
            exs = topk(mem, t["kind"], t["input"], k) if k else []
            ret_ms = (time.perf_counter() - t1) * 1e3
            text, d, lat = solve(t, exs, rules if "rules" in cond else {})
            t2 = time.perf_counter()
            v = l0.check(t, text)
            l0_us = (time.perf_counter() - t2) * 1e6
            tm = d.get("timings", {})
            up = len(json.dumps({"task": {k2: t[k2] for k2 in ("id", "kind", "instruction", "input")}, "candidate": text},
                                ensure_ascii=False).encode()) if v["verdict"] == "pass" else 0
            r = {"cond": cond, "id": t["id"], "kind": t["kind"], "correct": T.is_correct(t, text), "l0": v["verdict"],
                 "l0_code": v["code"], "latency_s": round(lat, 3), "retrieve_ms": round(ret_ms, 2), "l0_us": round(l0_us, 1),
                 "prompt_tokens": d["usage"]["prompt_tokens"], "completion_tokens": d["usage"]["completion_tokens"],
                 "prompt_tok_s": round(tm.get("prompt_per_second", 0), 1), "gen_tok_s": round(tm.get("predicted_per_second", 0), 1),
                 "uplink_bytes": up}
            rows.append(r)
            print("TASK " + json.dumps(r, ensure_ascii=False), flush=True)
    med = lambda xs: sorted(xs)[len(xs) // 2]
    summ = {}
    for cond in CONDS:
        rs = [r for r in rows if r["cond"] == cond]
        summ[cond] = {"n": len(rs), "acc": round(sum(r["correct"] for r in rs) / len(rs), 4),
                      "l0_pass": round(sum(r["l0"] == "pass" for r in rs) / len(rs), 4),
                      "latency_s_median": med([r["latency_s"] for r in rs]), "latency_s_p90": sorted(r["latency_s"] for r in rs)[int(0.9 * len(rs))],
                      "prompt_tokens_median": med([r["prompt_tokens"] for r in rs]),
                      "prompt_tok_s_median": med([r["prompt_tok_s"] for r in rs]), "gen_tok_s_median": med([r["gen_tok_s"] for r in rs]),
                      "retrieve_ms_median": med([r["retrieve_ms"] for r in rs]), "l0_us_median": med([r["l0_us"] for r in rs]),
                      "uplink_bytes_total": sum(r["uplink_bytes"] for r in rs),
                      "by_kind": {kd: round(sum(r["correct"] for r in rs if r["kind"] == kd) / max(1, sum(1 for r in rs if r["kind"] == kd)), 4)
                                  for kd in ("extract", "convert", "toolcall")}}
    print("RESULT " + json.dumps({"n": N, "seed": SEED, "k": K, "snapshot": snap_meta, "experience": exp_meta, "conds": CONDS, "snapshot_items": sum(len(v) for v in mem.values()),
                                  "load_s": round(load_s, 3), "summary": summ}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
