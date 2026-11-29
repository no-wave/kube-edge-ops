"""경험 규칙집 갱신 워크플로 단계(17장) — Argo CronWorkflow experience-update 가 부른다. 표준 라이브러리만 쓴다.

  update  fleet(Gitea book/fleet) main 의 apps/edge-slm/experience.json(지금 판본, 없으면 빈 규칙집)을 읽고
          새 학습 과제(시드 = 실행 시각에서 정한다) TRAIN 건으로 grpo_free 한 epoch 를 돌려 후보 규칙집을 만든다 → /tmp/cand.json
  gate    검증 과제(시드 300, VAL 건, 모델 temperature 0)로 none · 지금 판본 · 후보를 잰다
          통과: 후보 ≥ 지금 − EPS 이고 후보 ≥ none + MIN_GAIN. 결과 /tmp/gate.json, GATE 한 줄
          (단계마다 파드가 달라 후보는 출력 파라미터 → 환경 변수 CAND 로 넘긴다)
  pr      통과한 후보를 브랜치 experience/<ver> 의 apps/edge-slm/experience.json 으로 올리고 PR 을 연다
          서명·OCI 출고는 Mac(experience_release.py)이 PR 을 병합할 때 한다(서명 키는 Mac 에만)
"""
from __future__ import annotations

import base64
import json
import os
import random
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import grpo_free as G
import tasks as T

GITEA = os.environ.get("GITEA_URL", "http://gitea.control.svc:3000")
PATH = "apps/edge-slm/experience.json"
EPS, MIN_GAIN = float(os.environ.get("EPS", "0.01")), float(os.environ.get("MIN_GAIN", "0.01"))
TRAIN, VAL = int(os.environ.get("TRAIN", "60")), int(os.environ.get("VAL", "150"))


def gitea(method: str, path: str, body=None):
    auth = base64.b64encode(f"{os.environ['GITEA_USER']}:{os.environ['GITEA_PASSWORD']}".encode()).decode()
    req = urllib.request.Request(f"{GITEA}/api/v1{path}", method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read() or b"null")


def current() -> tuple[dict, str | None]:
    try:
        c = gitea("GET", f"/repos/book/fleet/contents/{PATH}?ref=main")
        return json.loads(base64.b64decode(c["content"])), c["sha"]
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return {"version": "e0", "rules": {k: [] for k in ("common", *G.KINDS)}}, None
        raise


def cmd_update(ver: str) -> None:
    cur, _ = current()
    seed = int(time.time()) // 60
    random.seed(seed)
    train = [t.to_dict() for t in T.generate(TRAIN, 10_000 + seed % 10_000)]
    E = cur["rules"]
    t0 = time.time()
    stats = {"mixed": 0, "candidates": 0}
    for b0 in range(0, len(train), 20):
        def roll(t, E=E):
            outs = []
            for _ in range(4):
                txt = G.slm(t, E, [], 0.8)
                v = G.M.verify(t, txt)
                outs.append((txt, v["pass"], v["why"]))
            return t, outs
        with ThreadPoolExecutor(16) as ex:
            groups = list(ex.map(roll, train[b0:b0 + 20]))
        cands = []
        for t, outs in groups:
            good = [o[0] for o in outs if o[1]]
            bad = [(o[0], o[2]) for o in outs if not o[1]]
            if good and bad:
                stats["mixed"] += 1
                cands.append((t["kind"], G.extract_rule(t, good, bad)))
        stats["candidates"] += len(cands)
        if cands:
            E, _ = G.consolidate(E, cands)
    cand = {"version": ver, "parent": cur["version"], "train_seed": 10_000 + seed % 10_000, "rules": E, "created_t_ns": time.time_ns()}
    open("/tmp/cand.json", "w").write(json.dumps(cand, ensure_ascii=False))
    print("UPDATE " + json.dumps({"version": ver, "parent": cur["version"], "seconds": round(time.time() - t0, 1), **stats,
                                  "n_rules": sum(len(v) for v in E.values())}, ensure_ascii=False), flush=True)


def load_cand() -> dict:
    """앞 단계의 후보. 단계마다 파드가 달라 Argo 출력 파라미터를 환경 변수 CAND 로 받는다."""
    return json.loads(os.environ.get("CAND") or open("/tmp/cand.json").read())


def cmd_gate() -> None:
    cur, _ = current()
    cand = load_cand()
    val = [t.to_dict() for t in T.generate(VAL, 300)]
    acc = {name: G.evaluate(val, E, None, 16)["acc"] for name, E in (("none", {}), ("current", cur["rules"]), ("candidate", cand["rules"]))}
    ok = acc["candidate"] >= acc["current"] - EPS and acc["candidate"] >= acc["none"] + MIN_GAIN
    open("/tmp/gate.json", "w").write("true" if ok else "false")
    cand["gate"] = {"acc": acc, "eps": EPS, "min_gain": MIN_GAIN, "val": VAL, "passed": ok}
    open("/tmp/cand.json", "w").write(json.dumps(cand, ensure_ascii=False))
    print("GATE " + json.dumps({"version": cand["version"], **cand["gate"], "t_ns": time.time_ns()}), flush=True)


def cmd_pr() -> None:
    cand = load_cand()
    _, sha = current()
    content = base64.b64encode((json.dumps(cand, ensure_ascii=False, indent=2) + "\n").encode()).decode()
    branch = f"experience/{cand['version']}"
    body = {"content": content, "branch": "main", "new_branch": branch, "message": f"경험 규칙집 후보 {cand['version']}"}
    if sha:
        gitea("PUT", f"/repos/book/fleet/contents/{PATH}", {**body, "sha": sha})
    else:
        gitea("POST", f"/repos/book/fleet/contents/{PATH}", body)
    g = cand["gate"]["acc"]
    pr = gitea("POST", "/repos/book/fleet/pulls", {
        "head": branch, "base": "main", "title": f"엣지 SLM 경험 규칙집 {cand['version']}(게이트 통과)",
        "body": f"검증 {cand['gate']['val']}건 정확도: none {g['none']}, 지금 {g['current']}, 후보 {g['candidate']}.\n"
                "서명·OCI 출고는 Mac 이 병합할 때 한다."})
    print("PR " + json.dumps({"version": cand["version"], "number": pr["number"], "branch": branch, "t_ns": time.time_ns()}), flush=True)


if __name__ == "__main__":
    c = sys.argv[1]
    {"update": lambda: cmd_update(sys.argv[2]), "gate": cmd_gate, "pr": cmd_pr}[c]()
