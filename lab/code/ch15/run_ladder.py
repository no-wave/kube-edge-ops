"""15장 검증 계단 실행기(Mac) — 클러스터에 ladder_run Job 을 띄우고 마지막 RESULT 줄을 받는다.

터널(lab/infra/edge/tunnel.sh up)이 열려 있고 install-judge.sh 로 워커·KEDA 가 서 있어야 한다.

기능 확인(저장하지 않는다)
  python3 lab/code/ch15/run_ladder.py --n 60 --seed 0
본 실측(lab/results/ch15/ 에 저장한다. 다른 실측과 겹치지 않을 때 돌린다)
  python3 lab/code/ch15/run_ladder.py --measure
    시드 0·1·2 × 300건(perturb, 감사 비율 1.0) → ladder_perturb.json
    시드 0·1·2 × 300건(정답 참조 judge 대조) → ladder_perturb_ref.json
    시드 0 × 150건(vLLM 이 푼 후보)        → ladder_vllm.json
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT_DIR = ROOT / "results" / "ch15"
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
NS = "train-eval"
IMAGE = "cl-al-ops/judge:0.1.0"


def kubectl(*args: str, input: str | None = None, check: bool = True) -> str:
    return subprocess.run(["kubectl", "-n", NS, *args], env=ENV, input=input, text=True,
                          capture_output=True, check=check).stdout


def run_job(n: int, seed: int, audit: float, source: str, ref: bool, timeout: int) -> dict:
    name = f"ladder-{source[:4]}-s{seed}-{int(time.time()) % 100000}"
    args = ["--n", str(n), "--seed", str(seed), "--audit-rate", str(audit), "--source", source,
            "--timeout", str(timeout), "--run-id", name] + (["--with-reference"] if ref else [])
    job = {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": NS, "labels": {"app": "ladder-run"}},
        "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": 3600, "template": {"spec": {
            "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/role": "central"},
            "enableServiceLinks": False,
            "containers": [{"name": "run", "image": IMAGE, "imagePullPolicy": "Never",
                            "command": ["python", "-u", "ladder_run.py", *args]}]}}},
    }
    kubectl("apply", "-f", "-", input=json.dumps(job))
    t0 = time.time()
    while True:
        st = json.loads(kubectl("get", "job", name, "-o", "json"))["status"]
        if st.get("succeeded") or st.get("failed"):
            break
        if time.time() - t0 > timeout + 120:
            raise TimeoutError(name)
        time.sleep(3)
    logs = kubectl("logs", f"job/{name}")
    line = next((l for l in reversed(logs.splitlines()) if l.startswith("RESULT ")), None)
    if line is None:
        raise RuntimeError(f"{name} 실패:\n{logs[-2000:]}")
    return json.loads(line[7:])


def summarize(runs: list[dict]) -> dict:
    def ms(path):
        xs = []
        for r in runs:
            v = r
            for k in path:
                v = v.get(k) if isinstance(v, dict) else None
            if isinstance(v, (int, float)):
                xs.append(v)
        if not xs:
            return None
        return {"mean": round(statistics.mean(xs), 4),
                "sd": round(statistics.stdev(xs), 4) if len(xs) > 1 else 0.0}
    keys = {
        "l0_precision": ("l0", "confusion", "precision"), "l0_recall": ("l0", "confusion", "recall"),
        "l1_precision_on_sent": ("l1", "confusion_on_sent", "precision"),
        "l1_recall_on_sent": ("l1", "confusion_on_sent", "recall"),
        "ladder_precision": ("ladder", "confusion", "precision"), "ladder_recall": ("ladder", "confusion", "recall"),
        "ladder_accuracy": ("ladder", "confusion", "accuracy"),
        "hitl_queued": ("l2", "hitl_queued"), "l1_latency_s_p50": ("l1", "latency_s_p50"),
        "l1_e2e_s_p50": ("l1", "e2e_s_p50"), "drain_s": ("l1", "drain_s"), "l0_us_p50": ("l0", "us_p50"),
    }
    return {k: ms(p) for k, p in keys.items()}


def save(name: str, runs: list[dict], extra: dict) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    vllm = json.loads(kubectl("get", "deploy", "vllm-judge", "-o", "json"))
    c = vllm["spec"]["template"]["spec"]["containers"][0]
    doc = {"measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "vllm_image": c["image"], "vllm_args": c["args"], "judge_image": IMAGE,
           **extra, "summary": summarize(runs), "runs": runs}
    (OUT_DIR / name).write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
    print("저장:", OUT_DIR / name)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=60)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--audit-rate", type=float, default=1.0)
    ap.add_argument("--source", choices=["perturb", "vllm"], default="perturb")
    ap.add_argument("--with-reference", action="store_true")
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--out", help="기능 확인 결과를 쓸 경로(lab/results 밖 권장)")
    ap.add_argument("--measure", action="store_true", help="본 실측을 돌려 lab/results/ch15/ 에 저장")
    a = ap.parse_args()
    if a.measure:
        for ref, name in ((False, "ladder_perturb.json"), (True, "ladder_perturb_ref.json")):
            runs = [run_job(300, s, 1.0, "perturb", ref, a.timeout) for s in (0, 1, 2)]
            save(name, runs, {"n": 300, "seeds": [0, 1, 2], "source": "perturb", "with_reference": ref})
        runs = [run_job(150, 0, 1.0, "vllm", False, a.timeout)]
        save("ladder_vllm.json", runs, {"n": 150, "seeds": [0], "source": "vllm", "with_reference": False})
        return
    r = run_job(a.n, a.seed, a.audit_rate, a.source, a.with_reference, a.timeout)
    s = json.dumps(r, ensure_ascii=False, indent=2)
    print(s)
    if a.out:
        Path(a.out).write_text(s + "\n")


if __name__ == "__main__":
    main()
