"""14장 증류 학생을 엣지로 보내는 실측 — PR 정리 → 출고(서명) → GitOps 이전 → 같은 노드 shadow → 승격.

단계(EXP 로 고른다, 기본 전부)
  pr       Gitea book/fleet 의 재학습 후보 PR 을 정리한다. 게이트를 통과한 가장 최근 후보(#2, p2)를 병합하고
           같은 파일을 만드는 앞선 후보(#1, p1)는 닫는다. 병합된 candidate.json 을 lab/fleet 에 옮긴다
  publish  증류 결과(run_distill.py, student-d1)와 대조용 Teacher 를 MLflow·ORAS·cosign 으로 출고한다(서명 키는 Mac 에만)
  gitops   11장 kubectl 로 올린 edge-vision 을 지우고 fleet apps/edge-vision(Argo CD, 사이트별)으로 옮긴다. 운영 v0
  shadow   site-a 에 후보를 shadow 로 띄우고 카메라 2,000장을 같은 영상으로 비교한다. 후보 둘(teacher, d1)을 차례로
           게이트: 창 10개 이상, 후보 오류 0, 후보 지연 p99 ≤ LAT_P99_MS, 정확도(측정용 gt) 운영 이상
  promote  카메라를 두 사이트에 돌리는 중에 site-a → site-b 순서로 운영 모델을 d1 으로 바꾸고 shadow 를 내린다
           교체 시간과 끊긴 영상 수, 교체 전후 운영 정확도
전제: 터널, kubectl -n data port-forward svc/s3 18333:8333, lab/results/ch14/distill.json
  lab/.venv/bin/python -u lab/code/ch14/release_e2e.py
결과: lab/results/ch14/release_e2e.json, publish_*.json
"""
import base64
import contextlib
import io
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
sys.path.insert(0, str(ROOT / "code" / "ch06"))
import al_select_e2e as ase  # noqa: E402
import fleet  # noqa: E402

OUT = ROOT / "results" / "ch14" / "release_e2e.json"
VIS = fleet.FLEET / "apps" / "edge-vision"
EXPS = os.environ.get("EXP", "pr,publish,gitops,shadow,promote").split(",")
LAT_P99_MS = 50.0          # 후보 배치 추론 p99 상한(카메라 묶음 대기 100ms 의 절반)
MIN_WINDOWS = 10
SHADOW_SCHED = "0:none:0,250:noise:2,500:noise:4,750:blur:2,1000:blur:4,1250:brightness:2,1500:brightness:4,1750:noise:5"
PY = str(ROOT / ".venv" / "bin" / "python")


# ---------- Gitea REST(포트포워드, 비밀번호는 Secret 에서 읽어 헤더로만) ----------
@contextlib.contextmanager
def gitea_api():
    pf = subprocess.Popen(["kubectl", "-n", "control", "port-forward", "svc/gitea", f"{fleet.PORT}:3000"],
                          env=fleet.ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(2.5)
        pw = base64.b64decode(fleet.kubectl("-n", "control", "get", "secret", "gitea-admin", "-o",
                                            "jsonpath={.data.password}")).decode()
        auth = base64.b64encode(f"book:{pw}".encode()).decode()

        def call(method: str, path: str, body=None):
            req = urllib.request.Request(f"http://127.0.0.1:{fleet.PORT}/api/v1{path}", method=method,
                                         data=None if body is None else json.dumps(body).encode(),
                                         headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as r:
                raw = r.read()
            return json.loads(raw) if raw.strip() else None
        yield call
    finally:
        pf.terminate()


def exp_pr() -> dict:
    t0 = time.time()
    with gitea_api() as api:
        prs = [p for p in api("GET", "/repos/book/fleet/pulls?state=open&limit=50") if p["head"]["ref"].startswith("retrain/")]
        prs.sort(key=lambda p: p["number"])
        info = [{"number": p["number"], "branch": p["head"]["ref"], "title": p["title"], "mergeable": p.get("mergeable")} for p in prs]
        keep, drop = prs[-1], prs[:-1]
        for p in drop:
            api("POST", f"/repos/book/fleet/issues/{p['number']}/comments",
                {"body": f"#{keep['number']} 가 같은 파일(apps/edge-vision/candidate.json)의 더 새 후보라 닫는다."})
            api("PATCH", f"/repos/book/fleet/pulls/{p['number']}", {"state": "closed"})
        api("POST", f"/repos/book/fleet/pulls/{keep['number']}/merge",
            {"Do": "merge", "merge_message_field": f"재학습 후보 병합 #{keep['number']}"})
        cand = api("GET", "/repos/book/fleet/contents/apps/edge-vision/candidate.json?ref=main")
    body = base64.b64decode(cand["content"])
    VIS.mkdir(parents=True, exist_ok=True)
    (VIS / "candidate.json").write_bytes(body)
    c = json.loads(body)
    return {"open": info, "merged": keep["number"], "closed": [p["number"] for p in drop], "candidate": c,
            "seconds": round(time.time() - t0, 2)}


# ---------- 출고 ----------
def prep_teacher() -> None:
    """대조용: 12장 Teacher ONNX 를 학생 출고 경로(eurosat/models/student-teacher)에 놓는다."""
    s3 = ase.s3_client()
    t = json.loads((ROOT / "results" / "ch12" / "teacher_t1.json").read_text())
    onnx = s3.get_object(Bucket="datasets", Key="triton/teacher/1/model.onnx")["Body"].read()
    s3.put_object(Bucket="datasets", Key="eurosat/models/student-teacher/model.onnx", Body=onnx)
    acc = t["accuracy"]
    m = {"tag": "teacher", "train_rows": t["pool_rows"], "epochs": t.get("epochs", 40), "seed": t.get("seed", 0),
         "params": t["params"], "onnx_bytes": len(onnx), "accuracy": acc, "note": "12장 Teacher(대조용 shadow 후보)"}
    s3.put_object(Bucket="datasets", Key="eurosat/models/student-teacher/metrics.json", Body=json.dumps(m).encode())


def publish(tag: str) -> dict:
    out = ROOT / "results" / "ch14" / f"publish_{tag}.json"
    subprocess.run([PY, str(ROOT / "code" / "ch11" / "publish_student.py"), "--tag", tag, "--out", str(out),
                    "--experiment", "ch14-distill"], env=fleet.ENV, check=True, capture_output=True, text=True)
    return json.loads(out.read_text())


def exp_publish() -> dict:
    d = json.loads((ROOT / "results" / "ch14" / "distill.json").read_text())
    cand = json.loads((VIS / "candidate.json").read_text())
    assert d["p2"] == cand["model_pt"], (d["p2"], cand["model_pt"])   # 병합된 후보에서 증류했다
    prep_teacher()
    res = {"d1": publish(d["tag"]), "teacher": publish("teacher")}
    return {k: {"ref": v["ref"], "bytes": v["bytes"], "seconds": v["seconds"]} for k, v in res.items()}


# ---------- fleet 편집 ----------
def overlay(site: str) -> Path:
    return VIS / "overlays" / site / "kustomization.yaml"


def set_overlay(site: str, live: str, shadow: str | None = None, shadow_config: str = "config.pbtxt") -> None:
    lines = overlay(site).read_text().split("\n")
    out, skip = [], False
    for ln in lines:
        if ln.startswith("components:"):
            out.append("components: [../../components/shadow]" if shadow else "components: []")
            continue
        if ln.startswith("configMapGenerator:"):
            skip = True
            out.append("configMapGenerator:")
            out += ["  - name: vision-model-ref", "    namespace: edge", "    literals:", f"      - MODEL_REF={live}"]
            if shadow:
                out += ["  - name: vision-shadow-ref", "    namespace: edge", "    literals:", f"      - MODEL_REF={shadow}",
                        f"      - TRITON_CONFIG=/etc/cl-al-ops/{shadow_config}"]
            continue
        if skip and ln.startswith("patches:"):
            skip = False
        if not skip:
            out.append(ln)
    overlay(site).write_text("\n".join(out))


def ds_pods(app: str, site: str) -> list[dict]:
    j = json.loads(ase.kubectl("-n", "edge", "get", "pods", "-l", f"app={app},cl-al-ops/site={site}", "-o", "json"))
    return j["items"]


def ready(p: dict) -> bool:
    return any(c["type"] == "Ready" and c["status"] == "True" for c in p.get("status", {}).get("conditions", []))


def wait_new_ready(app: str, site: str, old: set[str], timeout: float = 600) -> tuple[float, str]:
    end = time.time() + timeout
    while time.time() < end:
        for p in ds_pods(app, site):
            if p["metadata"]["name"] not in old and ready(p) and not p["metadata"].get("deletionTimestamp"):
                return time.time(), p["metadata"]["name"]
        time.sleep(1)
    raise TimeoutError(f"{app} {site}")


def wait_gone(app: str, site: str, timeout: float = 300) -> float:
    end = time.time() + timeout
    while time.time() < end:
        if not ds_pods(app, site):
            return time.time()
        time.sleep(1)
    raise TimeoutError(f"{app} {site} 남음")


def exp_gitops() -> dict:
    v0 = json.loads((ROOT / "results" / "ch11" / "publish_student_v0.json").read_text())["ref"]
    for s in ase.SITES:
        set_overlay(s, v0)
    t0 = time.time()
    commit = fleet.sync("엣지 비전을 fleet 으로 옮긴다(운영 v0)")
    ase.kubectl("-n", "edge", "delete", "daemonset", "edge-vision", "--ignore-not-found", "--wait=true")
    t_del = time.time()
    ase.kubectl("apply", "-f", str(fleet.FLEET / "argocd" / "edge-vision.yaml"))
    ready_at = {s: round(wait_new_ready(f"edge-vision", s, set())[0] - t_del, 1) for s in ase.SITES}
    return {"commit": commit, "delete_s": round(t_del - t0, 1), "ready_after_delete_s": ready_at}


# ---------- shadow ----------
def shadow_run(tag: str, ref: str, config: str) -> dict:
    v0 = json.loads((ROOT / "results" / "ch11" / "publish_student_v0.json").read_text())["ref"]
    old = {p["metadata"]["name"] for p in ds_pods("edge-vision-shadow", "site-a")}   # 앞 후보의 shadow 파드
    set_overlay("site-a", v0, ref, config)
    t0 = time.time()
    commit = fleet.sync(f"site-a: shadow {tag}")
    t_ready, pod = wait_new_ready("edge-vision-shadow", "site-a", old, 900)
    since = ase.now_iso()
    run = time.strftime(f"sh-{tag}-%H%M%S")[:40]
    cam = ase.start_cam("site-a", run, 2000, SHADOW_SCHED)
    ase.wait_done([cam], 2000 / ase.FPS + 180)
    time.sleep(5)
    text = ase.logs("edge", f"pod/{pod}", "shadow-eval", since)
    wins = [w for w in ase.tagged(text, "SHADOW") if w["run"] == run]
    errs = ase.tagged(text, "SHADOW_ERROR")
    agent = ase.tagged(ase.logs("edge", f"pod/{pod}", "agent", "2000-01-01T00:00:00Z"), "ACTIVE")
    n = sum(w["n"] for w in wins)
    wavg = lambda k: round(float(sum(w[k] * w["n"] for w in wins) / n), 4) if n else None
    p99 = max((w["lat_ms"]["shadow"]["p99"] or 0) for w in wins) if wins else None
    lat = {m: {"p50_median": float(np.median([w["lat_ms"][m]["p50"] for w in wins])),
               "p99_max": max(w["lat_ms"][m]["p99"] for w in wins)} for m in ("live", "shadow")} if wins else {}
    shadow_err = sum(w["errors"]["shadow"] for w in wins) + len([e for e in errs if e["model"] == "shadow"])
    checks = {"windows": len(wins) >= MIN_WINDOWS, "errors": shadow_err == 0,
              "latency": p99 is not None and p99 <= LAT_P99_MS,
              "accuracy": n > 0 and wavg("acc_shadow") >= wavg("acc_live")}
    res = {"tag": tag, "ref": ref, "commit": commit, "shadow_ready_s": round(t_ready - t0, 1), "run": run, "frames": n,
           "windows": len(wins), "agree": wavg("agree"), "acc_live": wavg("acc_live"), "acc_shadow": wavg("acc_shadow"),
           "latency_ms": lat, "shadow_errors": shadow_err, "agent": agent[-1] if agent else None,
           "checks": checks, "passed": all(checks.values()), "window_log": wins}
    print("SHADOW_RESULT", tag, json.dumps({k: v for k, v in res.items() if k != "window_log"}, ensure_ascii=False), flush=True)
    return res


def exp_shadow(pubs: dict) -> dict:
    out = {}
    out["teacher"] = shadow_run("teacher", pubs["teacher"]["ref"], "teacher.pbtxt")
    out["d1"] = shadow_run("d1", pubs["d1"]["ref"], "config.pbtxt")
    return out


# ---------- 승격 ----------
class LogTail:
    """파드가 지워지면 로그를 다시 받을 수 없다. 교체 전부터 kubectl logs -f 로 파일에 받아 둔다."""

    def __init__(self, pod: str, container: str, since: str) -> None:
        self.path = Path(f"/tmp/ch14-{pod}-{container}.log")
        self.f = self.path.open("w")
        self.p = subprocess.Popen(["kubectl", "-n", "edge", "logs", "-f", f"pod/{pod}", "-c", container, f"--since-time={since}"],
                                  env=fleet.ENV, stdout=self.f, stderr=subprocess.DEVNULL, text=True)

    def text(self) -> str:
        self.p.terminate(); self.f.close()
        return self.path.read_text()


def exp_promote(pubs: dict) -> dict:
    d1 = pubs["d1"]["ref"]
    v0 = json.loads((ROOT / "results" / "ch11" / "publish_student_v0.json").read_text())["ref"]
    old = {s: [p["metadata"]["name"] for p in ds_pods("edge-vision", s)] for s in ase.SITES}
    since = ase.now_iso()
    run = time.strftime("pr14-%H%M%S")
    frames = 2400
    sched = "0:noise:3,600:blur:3,1200:brightness:3,1800:noise:5"
    tails = {s: [LogTail(p, "al-select", since) for p in old[s]] for s in ase.SITES}
    cams = [ase.start_cam(s, f"{run}-{s}", frames, sched) for s in ase.SITES]
    t_cam = time.time()
    time.sleep(40)
    res = {"run": run, "frames": frames, "schedule": sched, "steps": []}
    pods = {s: list(old[s]) for s in ase.SITES}
    for s in ase.SITES:            # canary 순서: site-a 먼저, 확인 뒤 site-b
        set_overlay(s, d1)
        t0 = time.time()
        commit = fleet.sync(f"{s}: 운영 d1 승격, shadow 내림")
        t_new, pod = wait_new_ready("edge-vision", s, set(old[s]), 600)
        pods[s].append(pod)
        res["steps"].append({"site": s, "commit": commit["commit"], "t_commit_cam_s": round(t0 - t_cam, 1),
                             "ready_s": round(t_new - t0, 1), "pod": pod})
        time.sleep(20)
    gone = round(wait_gone("edge-vision-shadow", "site-a") - t_cam, 1)
    ase.wait_done(cams, frames / ase.FPS + 300)
    time.sleep(5)
    per_site = {}
    for s in ase.SITES:
        text = "".join(t.text() for t in tails[s]) + "".join(ase.logs("edge", f"pod/{p}", "al-select", since)
                                                             for p in pods[s] if p not in old[s])
        fr = [f for f in ase.tagged(text, "FRAME") if f["run"] == f"{run}-{s}"]
        seqs = sorted({f["seq"] for f in fr})
        step = next(x for x in res["steps"] if x["site"] == s)
        cut = step["t_commit_cam_s"] * ase.FPS
        before = [f for f in fr if f["seq"] < cut]
        after = [f for f in fr if f["seq"] >= cut + step["ready_s"] * ase.FPS + 50]
        gaps = [(a, b) for a, b in zip(seqs, seqs[1:]) if b - a > 1]
        acc = lambda xs: round(float(np.mean([f["pred"] == f["gt"] for f in xs])), 4) if xs else None
        by_phase = {}
        for f in fr:
            k = (f"{f['kind']}:{f['sev']}", "before" if f["seq"] < cut else "after")
            by_phase.setdefault(k, []).append(f["pred"] == f["gt"])
        per_site[s] = {"frames_seen": len(seqs), "frames_missing": frames - len(seqs),
                       "gaps": [{"from": a, "to": b, "missing": b - a - 1} for a, b in gaps],
                       "acc_before": acc(before), "acc_after": acc(after),
                       "acc_by_phase": {f"{k[0]}|{k[1]}": round(float(np.mean(v)), 4) for k, v in sorted(by_phase.items())}}
    res.update({"shadow_gone_s": gone, "sites": per_site, "v0": v0, "d1": d1})
    return res


def main() -> None:
    res = json.loads(OUT.read_text()) if OUT.exists() else {}
    save = lambda: (OUT.parent.mkdir(parents=True, exist_ok=True), OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2)))
    if "pr" in EXPS:
        res["pr"] = exp_pr(); save(); print("pr", json.dumps(res["pr"], ensure_ascii=False)[:400], flush=True)
    if "publish" in EXPS:
        res["publish"] = exp_publish(); save(); print("publish", json.dumps(res["publish"], ensure_ascii=False), flush=True)
    if "gitops" in EXPS:
        res["gitops"] = exp_gitops(); save(); print("gitops", json.dumps(res["gitops"], ensure_ascii=False), flush=True)
    if "shadow" in EXPS:
        res["shadow"] = exp_shadow(res["publish"]); save()
    if "promote" in EXPS:
        if not res["shadow"]["d1"]["passed"]:
            raise SystemExit("d1 shadow 게이트 실패, 승격하지 않는다")
        res["promote"] = exp_promote(res["publish"]); save()
        print("promote", json.dumps({k: v for k, v in res["promote"].items()}, ensure_ascii=False)[:1500], flush=True)


if __name__ == "__main__":
    main()
