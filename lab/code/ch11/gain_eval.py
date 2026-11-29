"""11장 라벨당 이득 — 엣지가 고른 후보에 참 라벨(오라클)을 붙여 학생을 다시 학습하고 전략끼리 비교한다.

al_select_e2e.py 의 select 실험이 S3 에 올린 picks(eurosat/picks/<실행>/<전략>.json)를 쓴다
GPU Job 하나가 전략(none=seed 1,000장만, random, entropy, margin, hybrid) × 시드 3개를 차례로 학습한다
  같은 창에서 같은 장수를 고른 그림자 선별이라 장수와 학습 단계 수가 전략끼리 같다
지표: test 2,700장 정확도. clean, 손상 종류별 강도 1~5 평균, 15개 손상 평균(mCA)
  라벨당 이득 = (전략 mCA − none mCA) / 라벨 수. random 과의 차이가 선별 자체의 몫이다
  BWT = clean 정확도 변화(옛 분포를 잊었는가)
  lab/.venv/bin/python -u lab/code/ch11/gain_eval.py [실행 id]   (없으면 al_select_e2e.json 의 마지막 select)
결과: lab/results/ch11/gain_eval.json
"""
import base64
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import boto3
import numpy as np

ROOT = Path(__file__).resolve().parents[2]
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
OUT = ROOT / "results" / "ch11" / "gain_eval.json"
STRATS = ("none", "random", "entropy", "margin", "hybrid")
SEEDS = (0, 1, 2)
IMAGE = "pytorch/pytorch:2.15.0-cuda13.4-cudnn9-runtime"


def kubectl(*args: str, inp: str | None = None, check: bool = True) -> str:
    return subprocess.run(["kubectl", *args], env=ENV, input=inp, capture_output=True, text=True, check=check).stdout


def s3_client():
    get = lambda k: base64.b64decode(kubectl("-n", "data", "get", "secret", "s3-credentials", "-o",
                                             f"jsonpath={{.data.{k}}}")).decode()
    return boto3.client("s3", endpoint_url="http://127.0.0.1:18333", region_name="us-east-1",
                        aws_access_key_id=get("AWS_ACCESS_KEY_ID"), aws_secret_access_key=get("AWS_SECRET_ACCESS_KEY"))


def summary(acc: dict) -> dict:
    kinds = {k: round(float(np.mean(acc[k])), 4) for k in ("noise", "blur", "brightness")}
    return {"clean": acc["clean"], **kinds, "mCA": round(float(np.mean([v for k in kinds for v in acc[k]])), 4)}


def run_job(name: str, variants: dict, tag_prefix: str, seeds=SEEDS) -> tuple[dict, float]:
    """variants: {이름: picks S3 키 또는 None(seed 만)}. 이름 × 시드마다 학생을 학습하고 metrics 를 모은다."""
    code = ROOT / "code" / "ch11"
    cm = kubectl("-n", "train-eval", "create", "configmap", "ch11-code", f"--from-file={code / 'train_student.py'}",
                 f"--from-file={code / 'corrupt.py'}", "--dry-run=client", "-o", "json")
    kubectl("apply", "-f", "-", inp=cm)
    lines = []
    for v, key in variants.items():
        for sd in seeds:
            extra = f" --picks {key}" if key else ""
            lines.append(f"PYTHONPATH=/tmp/py python -u /code/train_student.py --tag {tag_prefix}-{v}-s{sd} --seed {sd}{extra}")
    script = "set -e; pip -q install --target /tmp/py boto3==1.44.2 onnx==1.23.2; " + "; ".join(lines)
    job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": "train-eval"},
           "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": 86400, "template": {"spec": {
               "restartPolicy": "Never", "runtimeClassName": "nvidia",
               "tolerations": [{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"}],
               "containers": [{"name": "train", "image": IMAGE, "imagePullPolicy": "IfNotPresent", "command": ["sh", "-c", script],
                               "envFrom": [{"secretRef": {"name": "s3-credentials"}}],
                               "resources": {"limits": {"nvidia.com/gpu": 1, "memory": "16Gi"}, "requests": {"cpu": "2", "memory": "4Gi"}},
                               "volumeMounts": [{"name": "code", "mountPath": "/code"}]}],
               "volumes": [{"name": "code", "configMap": {"name": "ch11-code"}}]}}}}
    kubectl("-n", "train-eval", "delete", "job", name, "--ignore-not-found")
    kubectl("apply", "-f", "-", inp=json.dumps(job))
    t0 = time.time()
    while True:
        st = kubectl("-n", "train-eval", "get", "job", name, "-o", "jsonpath={.status.succeeded}/{.status.failed}")
        if st.startswith("1"):
            break
        if st.endswith("1"):
            print(kubectl("-n", "train-eval", "logs", f"job/{name}", "--tail=30"))
            raise SystemExit("학습 Job 실패")
        time.sleep(10)
    wall = time.time() - t0
    s3 = s3_client()
    runs = {}
    for v in variants:
        for sd in seeds:
            m = json.loads(s3.get_object(Bucket="datasets", Key=f"eurosat/models/student-{tag_prefix}-{v}-s{sd}/metrics.json")["Body"].read())
            runs.setdefault(v, []).append({"seed": sd, "n_picks": m["n_picks"], "train_rows": m["train_rows"],
                                           "train_s": m["seconds"]["train"], **summary(m["accuracy"]), "accuracy": m["accuracy"]})
    return runs, wall


def aggregate(runs: dict, base_name: str = "none") -> dict:
    agg = {}
    base = {k: np.mean([r[k] for r in runs[base_name]]) for k in ("clean", "noise", "blur", "brightness", "mCA")}
    for st, rs in runs.items():
        a = {k: {"mean": round(float(np.mean([r[k] for r in rs])), 4), "std": round(float(np.std([r[k] for r in rs])), 4)}
             for k in ("clean", "noise", "blur", "brightness", "mCA")}
        n = rs[0]["n_picks"]
        a["labels"] = n
        if n:
            a["gain_per_label_mCA"] = round((a["mCA"]["mean"] - base["mCA"]) / n, 6)
            a["gain_per_100_labels_mCA_pt"] = round((a["mCA"]["mean"] - base["mCA"]) / n * 100 * 100, 3)
            a["bwt_clean"] = round(a["clean"]["mean"] - base["clean"], 4)
        agg[st] = a
    return agg


def main() -> None:
    sel = json.loads((ROOT / "results" / "ch11" / "al_select_e2e.json").read_text())["select"][-1]
    rid = sys.argv[1] if len(sys.argv) > 1 else sel["run"]
    variants = {st: (f"eurosat/picks/{rid}/{st}.json" if st != "none" else None) for st in STRATS}
    runs, wall = run_job(f"gain-{rid}", variants, f"ch11-{rid}")
    agg = aggregate(runs)
    for st in ("entropy", "margin", "hybrid"):
        agg[st]["vs_random_mCA_pt"] = round((agg[st]["mCA"]["mean"] - agg["random"]["mCA"]["mean"]) * 100, 2)
    res = {"run": rid, "job_wall_s": round(wall, 1), "seeds": list(SEEDS), "aggregate": agg, "runs": runs,
           "note": "라벨은 오라클(참 클래스)이다. 12장에서 Teacher 자동 라벨·사람 검수로 바꾼다. mCA 는 noise·blur·brightness 강도 1~5 의 15개 평균"}
    allres = json.loads(OUT.read_text()) if OUT.exists() else {}
    allres[rid] = res
    OUT.write_text(json.dumps(allres, ensure_ascii=False, indent=2))
    print(json.dumps(agg, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
