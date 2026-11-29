"""13장 리플레이 재학습과 망각 게이트 실측.

1. 비교(sweep): Kubeflow Trainer TrainJob 하나가 finetune·replay·joint × 시드 3개로 단계 s1→s2→s3 를 돈다
   정확도 행렬 R, BWT, 마지막 영역별 정확도, 학습 시간
2. 운영 경로: Argo WorkflowTemplate vision-retrain 을 단계마다 낸다(TrainJob → 게이트 → PR)
     p1 replay(v0 → s1), p2 replay(p1 → s2, 버퍼 s1), p2f finetune(p1 → s2, 버퍼 없음), p3 replay(p2 → s3, 버퍼 s1·s2)
   게이트 판정, 워크플로 시간, PR 번호
전제: collect_stages.py 가 만든 lab/results/ch13/stages.json, 터널, kubectl -n data port-forward svc/s3 18333:8333
  lab/.venv/bin/python -u lab/code/ch13/retrain_e2e.py
결과: lab/results/ch13/retrain_e2e.json
"""
import json
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
sys.path.insert(0, str(ROOT / "code" / "ch13"))
import al_select_e2e as ase  # noqa: E402
import retrain_flow as rf  # noqa: E402

OUT = ROOT / "results" / "ch13" / "retrain_e2e.json"
CODE = ROOT / "code"


def code_configmap() -> None:
    files = [CODE / "ch13" / f for f in ("materialize.py", "train_cl.py", "retrain_flow.py")] + \
            [CODE / "ch11" / "train_student.py", CODE / "ch11" / "corrupt.py"]
    cm = ase.kubectl("-n", "train-eval", "create", "configmap", "ch13-code", *[f"--from-file={f}" for f in files],
                     "--dry-run=client", "-o", "json")
    ase.kubectl("apply", "-f", "-", inp=cm)


def wait_trainjob(name: str, timeout: float = 3600) -> float:
    t0 = time.time()
    while time.time() - t0 < timeout:
        st = json.loads(ase.kubectl("-n", "train-eval", "get", "trainjob", name, "-o", "json")).get("status", {})
        conds = {c["type"]: c["status"] for c in st.get("conditions", [])}
        if conds.get("Complete") == "True":
            return time.time() - t0
        if conds.get("Failed") == "True":
            raise SystemExit(f"{name} 실패 {st}")
        time.sleep(10)
    raise TimeoutError(name)


def ts(s: str) -> float:
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def run_workflow(params: dict) -> dict:
    name = f"vr-{params['tag']}"
    wf = {"apiVersion": "argoproj.io/v1alpha1", "kind": "Workflow", "metadata": {"name": name, "namespace": "train-eval"},
          "spec": {"workflowTemplateRef": {"name": "vision-retrain"},
                   "arguments": {"parameters": [{"name": k, "value": v} for k, v in params.items()]}}}
    ase.kubectl("-n", "train-eval", "delete", "workflow", name, "--ignore-not-found")
    ase.kubectl("apply", "-f", "-", inp=json.dumps(wf))
    while True:
        w = json.loads(ase.kubectl("-n", "train-eval", "get", "workflow", name, "-o", "json"))
        if w.get("status", {}).get("phase") in ("Succeeded", "Failed", "Error"):
            break
        time.sleep(10)
    st = w["status"]
    text = ase.kubectl("-n", "train-eval", "logs", "-l", f"workflows.argoproj.io/workflow={name}", "-c", "main",
                       "--tail=-1", "--prefix=false", check=False)
    steps = {n["displayName"]: {"phase": n["phase"], "s": round(ts(n["finishedAt"]) - ts(n["startedAt"]), 1)}
             for n in st["nodes"].values() if n["type"] == "Pod" and n.get("finishedAt")}
    skipped = [n["displayName"] for n in st["nodes"].values() if n["phase"] == "Skipped"]
    return {"workflow": name, "params": params, "phase": st["phase"],
            "wall_s": round(ts(st["finishedAt"]) - ts(st["startedAt"]), 1), "steps": steps, "skipped": skipped,
            "train": (ase.tagged(text, "TRAIN") or [None])[-1], "gate": (ase.tagged(text, "GATE") or [None])[-1],
            "pr": (ase.tagged(text, "PR") or [None])[-1]}


def main() -> None:
    stages = json.loads((ROOT / "results" / "ch13" / "stages.json").read_text())
    keys = [s["materialize"]["key"] for s in stages["stages"]]
    code_configmap()
    res = json.loads(OUT.read_text()) if OUT.exists() else {}
    res["stages"] = keys
    tag = stages["tag"]
    if "sweep" not in res or res["sweep"].get("tag") != tag:
        name = f"cl-sweep-{tag}"
        ase.kubectl("-n", "train-eval", "delete", "trainjob", name, "--ignore-not-found")
        ase.kubectl("apply", "-f", "-", inp=json.dumps(rf.trainjob(name, ["sweep", "--tag", tag, "--stages", *keys])))
        wall = wait_trainjob(name)
        sw = json.loads(ase.s3_client().get_object(Bucket="datasets", Key=f"eurosat/cl/{tag}/sweep.json")["Body"].read())
        res["sweep"] = {"tag": tag, "trainjob": name, "wall_s": round(wall, 1), **sw}
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
        print("sweep", json.dumps(sw["summary"], ensure_ascii=False), flush=True)
    s1, s2, s3 = keys
    pt = lambda t: f"eurosat/models/cl-{t}/model.pt"
    plan = [{"tag": f"{tag}-p1", "init": "v0", "new": s1, "buffer": "", "method": "replay"},
            {"tag": f"{tag}-p2", "init": pt(f"{tag}-p1"), "new": s2, "buffer": s1, "method": "replay"},
            {"tag": f"{tag}-p2f", "init": pt(f"{tag}-p1"), "new": s2, "buffer": "", "method": "finetune"},
            {"tag": f"{tag}-p3", "init": pt(f"{tag}-p2"), "new": s3, "buffer": f"{s1} {s2}", "method": "replay"}]
    res["workflows"] = []
    for p in plan:
        r = run_workflow(p)
        res["workflows"].append(r)
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
        print(p["tag"], r["phase"], r["wall_s"], json.dumps(r["gate"], ensure_ascii=False), r["pr"], flush=True)


if __name__ == "__main__":
    main()
