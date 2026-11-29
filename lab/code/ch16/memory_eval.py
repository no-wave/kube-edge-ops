"""16장 동적 few-shot 메모리 — 가중치를 고정한 SLM 이 검증 통과 사례를 쌓아 가며 나아지는지 잰다.

흐름(한 조건, 한 시드)
  과제 흐름(15장 tasks.generate)을 ROUND 건씩 나눠 돈다. 한 라운드 안에서는 라운드 시작 때의 메모리 스냅샷만 쓴다
  (엣지는 스냅샷을 받아 쓰고 중앙은 라운드 끝에 새 스냅샷을 낸다. 17장에서 이 스냅샷을 OCI 로 배포한다)
    1. 검색: 과제 입력과 비슷한 사례 top-k(같은 종류만, Qdrant 코사인)
    2. 풀이: SLM(vllm-slm, Qwen3.5-4B, temperature 0)
    3. 검증: L0(규칙, 동기) → L0 통과분만 L1(vllm-judge, 정답 없이)
    4. 갱신(라운드 끝)
       verified  L0·L1 을 둘 다 통과한 답을 사례로 넣는다
       critique  떨어진 답은 중앙 교정자(judge 모델)가 L0·L1 이유를 보고 고친 답을 낸다. 고친 답도 L0·L1 을 통과하면
                 "틀린 답 → 비평 → 고친 답" 사례로 넣는다
       prune     사례마다 검색된 횟수와 그때 풀이가 검증을 통과한 비율을 센다. 3번 이상 쓰였는데 통과율이 0.5 미만이면 뺀다
  채점(is_correct, 정답 대조)은 측정에만 쓰고 메모리 갱신에는 쓰지 않는다
조건: none(k=0) · static(종류마다 사람이 고른 고정 예시 1개, 모두 3개 중 같은 종류) · verified · critique · critique_prune
임베딩: 문자 3-gram·단어 해시 512차원(외부 모델을 받지 않는다. 결정적)
결과: 마지막 줄 RESULT {json}
  python memory_eval.py --n 600 --round 50 --seeds 0 1 2 --k 3
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import re
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import l0
import l1
import tasks as T

SLM_URL = os.environ.get("SLM_URL", "http://vllm-slm.train-eval.svc:8000/v1/chat/completions")
QDRANT = os.environ.get("QDRANT_URL", "http://qdrant.data.svc:6333")
DIM = 512
CONDITIONS = ("none", "static", "verified", "critique", "critique_prune")


# ---------- 임베딩·Qdrant ----------
def embed(text: str) -> list[float]:
    v = [0.0] * DIM
    s = re.sub(r"\s+", " ", text.lower())
    feats = [s[i:i + 3] for i in range(len(s) - 2)] + re.findall(r"[\w./-]+", s)
    for f in feats:
        h = int.from_bytes(hashlib.blake2b(f.encode(), digest_size=8).digest(), "little")
        v[h % DIM] += 1.0 if (h >> 63) == 0 else -1.0
    n = math.sqrt(sum(x * x for x in v)) or 1.0
    return [x / n for x in v]


def qd(method: str, path: str, body=None):
    req = urllib.request.Request(QDRANT + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read() or b"null")


class Memory:
    """조건·시드마다 컬렉션 하나. 라운드 시작 때 스냅샷(전체 점 목록)을 떠서 그 라운드 검색에 쓴다."""

    def __init__(self, name: str) -> None:
        self.name = name
        try:
            qd("DELETE", f"/collections/{name}")
        except Exception:  # noqa: BLE001
            pass
        qd("PUT", f"/collections/{name}", {"vectors": {"size": DIM, "distance": "Cosine"}})
        self.next_id = 0
        self.stats: dict[int, list[int]] = {}      # id → [쓰인 횟수, 그때 검증 통과 수]

    def add(self, items: list[dict]) -> None:
        if not items:
            return
        pts = []
        for it in items:
            pts.append({"id": self.next_id, "vector": embed(it["input"]), "payload": it})
            self.stats[self.next_id] = [0, 0]
            self.next_id += 1
        qd("PUT", f"/collections/{self.name}/points?wait=true", {"points": pts})

    def search(self, kind: str, text: str, k: int) -> list[dict]:
        r = qd("POST", f"/collections/{self.name}/points/search",
               {"vector": embed(text), "limit": k, "with_payload": True,
                "filter": {"must": [{"key": "kind", "match": {"value": kind}}]}})
        return [{"id": p["id"], "score": p["score"], **p["payload"]} for p in r["result"]]

    def delete(self, ids: list[int]) -> None:
        if ids:
            qd("POST", f"/collections/{self.name}/points/delete?wait=true", {"points": ids})
            for i in ids:
                self.stats.pop(i, None)

    def size(self) -> int:
        return qd("POST", f"/collections/{self.name}/points/count", {"exact": True})["result"]["count"]

    def payloads(self) -> list[dict]:
        out, off = [], None
        while True:
            r = qd("POST", f"/collections/{self.name}/points/scroll", {"limit": 256, "offset": off, "with_payload": True})
            out += [p["payload"] for p in r["result"]["points"]]
            off = r["result"].get("next_page_offset")
            if off is None:
                return out


# ---------- 풀이·교정 ----------
def chat(url: str, model: str, messages: list[dict], max_tokens: int = 256) -> tuple[str, dict]:
    body = {"model": model, "messages": messages, "temperature": 0, "max_tokens": max_tokens,
            "chat_template_kwargs": {"enable_thinking": False}}
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=180) as r:
                d = json.load(r)
            return d["choices"][0]["message"]["content"], d["usage"]
        except Exception:  # noqa: BLE001
            if attempt == 2:
                raise
            time.sleep(2)


def example_block(ex: dict) -> str:
    if ex.get("critique"):
        return (f"[예시 입력]\n{ex['input']}\n[틀린 답]\n{ex['wrong']}\n[비평]\n{ex['critique']}\n[고친 답]\n{ex['answer']}")
    return f"[예시 입력]\n{ex['input']}\n[답]\n{ex['answer']}"


def solve(task: dict, examples: list[dict]) -> tuple[str, dict]:
    ex = "\n\n".join(example_block(e) for e in examples)
    user = task["instruction"] + (f"\n\n아래 예시를 참고하라.\n\n{ex}" if examples else "") + f"\n\n[입력]\n{task['input']}\n[답]"
    return chat(SLM_URL, "slm", [{"role": "user", "content": user}])


def correct(task: dict, wrong: str, why: str) -> str:
    """중앙 교정자: 떨어진 답과 검증 이유를 보고 고친 답을 낸다(정답은 보지 않는다)."""
    user = (f"[과제 지시]\n{task['instruction']}\n\n[입력]\n{task['input']}\n\n[틀린 답]\n{wrong}\n\n[검증 결과]\n{why}\n\n"
            "검증 결과를 근거로 틀린 답을 고쳐라. 지시한 형식의 JSON 객체 하나로만 답하라.")
    return chat(l1.JUDGE_URL, l1.JUDGE_MODEL, [{"role": "user", "content": user}])[0]


def verify(task: dict, text: str) -> dict:
    v0 = l0.check(task, text)
    if v0["verdict"] != "pass":
        return {"pass": False, "l0": v0, "l1": None, "why": f"L0 {v0['code']}: {v0['detail']}"}
    v1 = l1.judge(task, text, with_reference=False)
    return {"pass": v1["verdict"] == "pass", "l0": v0, "l1": v1, "why": f"L1 {v1['verdict']}: {v1.get('reason', '')}"}


def static_examples() -> dict[str, list[dict]]:
    """사람이 고른 고정 예시: 다른 시드의 과제에 정답을 그대로 단다(종류마다 1개)."""
    out = {}
    for t in T.generate(3, seed=999):
        out[t.kind] = [{"kind": t.kind, "input": t.input, "answer": json.dumps(t.gold, ensure_ascii=False)}]
    return out


# ---------- 한 조건 ----------
def run_condition(cond: str, seed: int, n: int, rnd: int, k: int, workers: int) -> dict:
    tasks = [t.to_dict() for t in T.generate(n, seed)]
    mem = Memory(f"fewshot-{cond}-s{seed}") if cond not in ("none", "static") else None
    fixed = static_examples()
    rounds, records = [], []
    lock = threading.Lock()
    for r0 in range(0, n, rnd):
        batch = tasks[r0:r0 + rnd]
        msize = mem.size() if mem else 0

        def one(t: dict) -> dict:
            exs = [] if cond == "none" else fixed[t["kind"]] if cond == "static" else mem.search(t["kind"], t["input"], k)
            t0 = time.perf_counter()
            text, usage = solve(t, exs)
            lat = time.perf_counter() - t0
            v = verify(t, text)
            rec = {"id": t["id"], "kind": t["kind"], "round": r0 // rnd, "correct": T.is_correct(t, text), "passed": v["pass"],
                   "l0": v["l0"]["verdict"], "l1": v["l1"]["verdict"] if v["l1"] else None, "ex_ids": [e.get("id") for e in exs],
                   "ex_wrong": sum(1 for e in exs if e.get("gold_ok") is False), "prompt_tokens": usage["prompt_tokens"],
                   "solve_s": round(lat, 3)}
            new = None
            if mem is not None:
                if v["pass"]:
                    new = {"kind": t["kind"], "input": t["input"], "answer": text.strip(), "source": "verified"}
                elif cond.startswith("critique"):
                    fix = correct(t, text, v["why"])
                    vf = verify(t, fix)
                    rec["corrected"] = vf["pass"]
                    if vf["pass"]:
                        new = {"kind": t["kind"], "input": t["input"], "answer": fix.strip(), "wrong": text.strip(),
                               "critique": v["why"][:300], "source": "critique"}
                if new is not None:
                    new["gold_ok"] = T.is_correct(t, new["answer"])     # 측정용(메모리 오염률). 검색·정리에는 쓰지 않는다
                    new["task_id"] = t["id"]
            with lock:
                if mem is not None:
                    for i in rec["ex_ids"]:
                        if i in mem.stats:
                            mem.stats[i][0] += 1
                            mem.stats[i][1] += int(v["pass"])
            return rec, new

        with ThreadPoolExecutor(workers) as ex:
            out = list(ex.map(one, batch))
        recs = [o[0] for o in out]
        records += recs
        pruned = 0
        if mem is not None:
            mem.add([o[1] for o in out if o[1] is not None])
            if cond == "critique_prune":
                drop = [i for i, (u, w) in mem.stats.items() if u >= 3 and w / u < 0.5]
                mem.delete(drop)
                pruned = len(drop)
        rounds.append({"round": r0 // rnd, "memory_before": msize, "acc": round(sum(r["correct"] for r in recs) / len(recs), 4),
                       "pass_rate": round(sum(r["passed"] for r in recs) / len(recs), 4), "pruned": pruned,
                       "added": sum(1 for o in out if o[1] is not None),
                       "prompt_tokens_mean": round(sum(r["prompt_tokens"] for r in recs) / len(recs), 1)})
        print("ROUND " + json.dumps({"cond": cond, "seed": seed, **rounds[-1]}), flush=True)
    final = mem.payloads() if mem else []
    half = [r for r in records if r["round"] >= len(rounds) // 2]
    by_kind = {}
    for kd in ("extract", "convert", "toolcall"):
        xs = [r for r in half if r["kind"] == kd]
        by_kind[kd] = round(sum(r["correct"] for r in xs) / len(xs), 4) if xs else None
    return {"cond": cond, "seed": seed, "rounds": rounds,
            "acc": round(sum(r["correct"] for r in records) / len(records), 4),
            "acc_second_half": round(sum(r["correct"] for r in half) / len(half), 4), "acc_second_half_by_kind": by_kind,
            "memory_final": len(final), "memory_sources": {s: sum(1 for p in final if p["source"] == s) for s in ("verified", "critique")},
            "memory_wrong": sum(1 for p in final if not p["gold_ok"]),
            "used_wrong_example_rate": round(sum(1 for r in records if r["ex_wrong"]) / len(records), 4),
            "solve_s_median": sorted(r["solve_s"] for r in records)[len(records) // 2],
            "corrected": sum(1 for r in records if r.get("corrected")), "correction_tried": sum(1 for r in records if "corrected" in r)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=600)
    ap.add_argument("--round", type=int, default=50)
    ap.add_argument("--k", type=int, default=3)
    ap.add_argument("--seeds", nargs="*", type=int, default=[0, 1, 2])
    ap.add_argument("--conds", nargs="*", default=list(CONDITIONS))
    ap.add_argument("--workers", type=int, default=16)
    a = ap.parse_args()
    t0 = time.time()
    jobs = [(c, s) for s in a.seeds for c in a.conds]
    with ThreadPoolExecutor(len(jobs)) as ex:
        runs = list(ex.map(lambda cs: run_condition(cs[0], cs[1], a.n, a.round, a.k, a.workers), jobs))
    summ = {}
    for c in a.conds:
        rs = [r for r in runs if r["cond"] == c]
        mean = lambda key: round(sum(r[key] for r in rs) / len(rs), 4)
        sd = lambda key: round(math.sqrt(sum((r[key] - mean(key)) ** 2 for r in rs) / len(rs)), 4)
        summ[c] = {"acc": mean("acc"), "acc_sd": sd("acc"), "acc_second_half": mean("acc_second_half"),
                   "acc_second_half_sd": sd("acc_second_half"), "memory_final": mean("memory_final"),
                   "memory_wrong": mean("memory_wrong"), "used_wrong_example_rate": mean("used_wrong_example_rate")}
    print("RESULT " + json.dumps({"args": vars(a), "wall_s": round(time.time() - t0, 1), "summary": summ, "runs": runs},
                                 ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
