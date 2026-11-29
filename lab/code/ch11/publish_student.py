"""학생 모델 출고(11장) — S3 의 학습 결과(ONNX·metrics)를 MLflow 에 등록하고 OCI 아티팩트로 올려 서명한다.

6장 publish_model.py 와 같은 경로다(MLflow → ORAS push → cosign 서명 → 모델 버전에 oci 태그). 레포는 models/eurosat-student
  python publish_student.py --tag v0 --out ../../results/ch11/publish_student_v0.json
전제: kubectl -n data port-forward svc/s3 18333:8333, 터널(15000). 서명 키는 Mac ~/.config/cl-al-ops 에만 있다
"""
import argparse
import base64
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import boto3
import mlflow
from mlflow.tracking import MlflowClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ch06"))
from publish_model import ARTIFACT_TYPE, BIN, COSIGN_DIR, ENV, MLFLOW_PORT, SIGNING_CONFIG, ZOT, sh  # noqa: E402

REPO = "models/eurosat-student"
NAME = "eurosat-student"
CLASSES = ["AnnualCrop", "Forest", "HerbaceousVegetation", "Highway", "Industrial", "Pasture", "PermanentCrop",
           "Residential", "River", "SeaLake"]


def s3_client():
    get = lambda k: base64.b64decode(sh("kubectl", "-n", "data", "get", "secret", "s3-credentials", "-o",
                                       f"jsonpath={{.data.{k}}}")).decode()
    return boto3.client("s3", endpoint_url="http://127.0.0.1:18333", region_name="us-east-1",
                        aws_access_key_id=get("AWS_ACCESS_KEY_ID"), aws_secret_access_key=get("AWS_SECRET_ACCESS_KEY"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--experiment", default="ch11-eurosat-student")
    a = ap.parse_args()
    t0 = time.perf_counter()
    s3 = s3_client()
    work = Path(tempfile.mkdtemp(prefix="student-"))
    prefix = f"eurosat/models/student-{a.tag}"
    s3.download_file("datasets", f"{prefix}/model.onnx", str(work / "model.onnx"))
    metrics = json.loads(s3.get_object(Bucket="datasets", Key=f"{prefix}/metrics.json")["Body"].read())
    pf = subprocess.Popen(["kubectl", "-n", "registry", "port-forward", "svc/mlflow", f"{MLFLOW_PORT}:5000"],
                          env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(3)
        mlflow.set_tracking_uri(f"http://127.0.0.1:{MLFLOW_PORT}")
        mlflow.set_experiment(a.experiment)
        client = MlflowClient()
        acc = metrics["accuracy"]
        # 강도별 5개면 acc_<손상>_s<강도>, 하나면(14장 증류 metrics) 강도 1~5 평균 acc_<손상>_mean
        flat = {"acc_clean": acc["clean"], **{(f"acc_{k}_s{i + 1}" if len(acc[k]) > 1 else f"acc_{k}_mean"): v
                                              for k in ("noise", "blur", "brightness") for i, v in enumerate(acc[k])}}
        with mlflow.start_run(run_name=f"{NAME}-{a.tag}") as run:
            mlflow.log_params({k: metrics[k] for k in ("train_rows", "epochs", "seed", "params")})
            mlflow.log_metrics(flat)
            card = {"name": NAME, "version": a.tag, "mlflow_run_id": run.info.run_id, "classes": CLASSES,
                    "input": {"name": "image", "shape": ["N", 64, 64, 3], "dtype": "float32", "range": "0~255 RGB HWC"},
                    "output": [{"name": "logits", "shape": ["N", 10]}, {"name": "embedding", "shape": ["N", 64]}],
                    "metrics": flat, "train_rows": metrics["train_rows"]}
            (work / "card.json").write_text(json.dumps(card, ensure_ascii=False, indent=2))
            mlflow.log_artifact(str(work / "model.onnx"), "model")
            mlflow.log_artifact(str(work / "card.json"), "model")
            source = f"{run.info.artifact_uri}/model"
        try:
            client.create_registered_model(NAME)
        except Exception:
            pass
        mv = client.create_model_version(NAME, source=source, run_id=run.info.run_id)
        t_mlflow = time.perf_counter()
        zpw = base64.b64decode(sh("kubectl", "-n", "registry", "get", "secret", "zot-auth", "-o",
                                  "jsonpath={.data.password}")).decode()
        out = sh(str(BIN / "oras"), "push", "--plain-http", "-u", "book", "-p", zpw, f"{ZOT}/{REPO}:{a.tag}",
                 "--artifact-type", ARTIFACT_TYPE,
                 "--annotation", f"org.opencontainers.image.version={a.tag}",
                 "--annotation", f"cl-al-ops.mlflow.run_id={run.info.run_id}",
                 "--annotation", f"cl-al-ops.mlflow.model_version={mv.version}",
                 "model.onnx:application/vnd.onnx.model", "card.json:application/vnd.cl-al-ops.model.card.v1+json",
                 "--format", "json", cwd=work)
        digest = json.loads(out)["digest"]
        t_push = time.perf_counter()
        subprocess.run([str(BIN / "cosign"), "sign", "-y", "--key", str(COSIGN_DIR / "cosign.key"),
                        "--signing-config", str(SIGNING_CONFIG), "--allow-http-registry",
                        "--registry-username", "book", "--registry-password", zpw, f"{ZOT}/{REPO}@{digest}"],
                       env={**ENV, "COSIGN_PASSWORD": (COSIGN_DIR / "cosign.password").read_text().strip()},
                       capture_output=True, text=True, check=True)
        t_sign = time.perf_counter()
        client.set_model_version_tag(NAME, mv.version, "oci.ref", f"registry.cl-al-ops.local/{REPO}:{a.tag}")
        client.set_model_version_tag(NAME, mv.version, "oci.digest", digest)
    finally:
        pf.terminate()
    res = {"tag": a.tag, "ref": f"{REPO}:{a.tag}@{digest}", "digest": digest, "mlflow_run_id": run.info.run_id,
           "mlflow_model_version": mv.version, "bytes": {p.name: p.stat().st_size for p in work.iterdir()},
           "training": metrics,
           "seconds": {"mlflow": round(t_mlflow - t0, 2), "push": round(t_push - t_mlflow, 2),
                       "sign": round(t_sign - t_push, 2), "total": round(time.perf_counter() - t0, 2)}}
    Path(a.out).write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print("PUBLISH " + json.dumps(res, ensure_ascii=False))


if __name__ == "__main__":
    main()
