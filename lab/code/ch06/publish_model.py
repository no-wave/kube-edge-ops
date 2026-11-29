"""6장 모델 출고 — 학습 → MLflow 기록·등록 → ONNX → OCI 아티팩트(ORAS) → cosign 서명.

Mac 에서 lab/.venv 로 실행한다. 터널(15000: Zot)이 열려 있어야 하고, MLflow 는 이 스크립트가 port-forward 로 붙인다.
  lab/.venv/bin/python lab/code/ch06/publish_model.py --version 1
  --unsigned      서명하지 않는다(엣지 거부 시험용)
모델: 센서 8채널 PCA 오토인코더. 출력은 행마다 재구성 오차(이상 점수)다. 8장 드리프트 실습이 이어 쓴다.
아티팩트: registry.cl-al-ops.local/models/sensor-ae:<version>
  artifactType application/vnd.cl-al-ops.model.v1
  layers       model.onnx(application/vnd.onnx.model), card.json(application/vnd.cl-al-ops.model.card.v1+json)
MLflow 모델 버전에는 oci.ref·oci.digest 태그를 되적어 레지스트리와 양방향으로 잇는다.
마지막 줄에 PUBLISH {...} JSON 을 찍는다.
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

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
import mlflow  # noqa: E402
import numpy as np  # noqa: E402
import onnx  # noqa: E402
import onnxruntime as ort  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402
from onnx import TensorProto, helper, numpy_helper  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
KUBECONFIG = os.path.expanduser("~/.kube/cl-al-ops.yaml")
ENV = {**os.environ, "KUBECONFIG": KUBECONFIG}
ZOT = "127.0.0.1:15000"
REPO = "models/sensor-ae"
ARTIFACT_TYPE = "application/vnd.cl-al-ops.model.v1"
COSIGN_DIR = Path.home() / ".config" / "cl-al-ops"
SIGNING_CONFIG = ROOT / "infra" / "h200" / "registry" / "signing-config.json"
MLFLOW_PORT = 15001
CHANNELS, COMPONENTS = 8, 3
BIN = Path.home() / ".local" / "bin"


def sh(*args: str, **kw) -> str:
    return subprocess.run(list(args), env=ENV, capture_output=True, text=True, check=True, **kw).stdout


def synth(n: int, seed: int) -> np.ndarray:
    """sensor_sim.py 와 같은 꼴의 합성 신호(채널마다 위상이 다른 사인 + 잡음)."""
    rng = np.random.default_rng(seed)
    t = np.arange(n)[:, None] / 20.0
    ph = np.arange(CHANNELS)[None, :] / CHANNELS
    return (np.sin(2 * np.pi * (t / 60 + ph)) + rng.normal(0, 0.1, (n, CHANNELS))).astype(np.float32)


def build_onnx(mu: np.ndarray, w: np.ndarray, path: Path) -> None:
    """score = mean((x - ((x-mu) W W^T + mu))^2, axis=1)"""
    inits = [numpy_helper.from_array(mu.astype(np.float32), "mu"),
             numpy_helper.from_array(w.astype(np.float32), "W"),
             numpy_helper.from_array(w.T.astype(np.float32).copy(), "Wt"),
             numpy_helper.from_array(np.array([1], dtype=np.int64), "axes")]
    nodes = [helper.make_node("Sub", ["x", "mu"], ["xc"]),
             helper.make_node("MatMul", ["xc", "W"], ["z"]),
             helper.make_node("MatMul", ["z", "Wt"], ["rc"]),
             helper.make_node("Sub", ["xc", "rc"], ["err"]),
             helper.make_node("Mul", ["err", "err"], ["sq"]),
             helper.make_node("ReduceMean", ["sq", "axes"], ["score"], keepdims=0)]
    g = helper.make_graph(nodes, "sensor_ae",
                          [helper.make_tensor_value_info("x", TensorProto.FLOAT, ["N", CHANNELS])],
                          [helper.make_tensor_value_info("score", TensorProto.FLOAT, ["N"])], inits)
    m = helper.make_model(g, opset_imports=[helper.make_opsetid("", 18)], producer_name="cl-al-ops")
    m.ir_version = 10
    onnx.checker.check_model(m)
    onnx.save(m, path)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", required=True)
    ap.add_argument("--unsigned", action="store_true")
    a = ap.parse_args()
    t_start = time.perf_counter()
    seed = int("".join(c for c in a.version if c.isdigit()) or 0)

    # 학습: PCA 오토인코더
    train, test = synth(6000, seed), synth(2000, seed + 1000)
    mu = train.mean(0)
    _, _, vt = np.linalg.svd(train - mu, full_matrices=False)
    w = vt[:COMPONENTS].T
    work = Path(tempfile.mkdtemp(prefix="publish-"))
    build_onnx(mu, w, work / "model.onnx")
    sess = ort.InferenceSession(str(work / "model.onnx"), providers=["CPUExecutionProvider"])
    s_test = sess.run(None, {"x": test})[0]
    metrics = {"recon_mse_test": float(s_test.mean()), "score_p99_test": float(np.quantile(s_test, 0.99))}
    t_train = time.perf_counter()

    # MLflow 기록·등록
    pf = subprocess.Popen(["kubectl", "-n", "registry", "port-forward", "svc/mlflow", f"{MLFLOW_PORT}:5000"],
                          env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(3)
        mlflow.set_tracking_uri(f"http://127.0.0.1:{MLFLOW_PORT}")
        mlflow.set_experiment("ch06-sensor-ae")
        client = MlflowClient()
        with mlflow.start_run(run_name=f"sensor-ae-{a.version}") as run:
            mlflow.log_params({"channels": CHANNELS, "components": COMPONENTS, "seed": seed, "train_rows": len(train)})
            mlflow.log_metrics(metrics)
            card = {"name": "sensor-ae", "version": a.version, "mlflow_run_id": run.info.run_id,
                    "input": {"name": "x", "shape": ["N", CHANNELS], "dtype": "float32"},
                    "output": {"name": "score", "shape": ["N"]}, "threshold": metrics["score_p99_test"],
                    "metrics": metrics}
            (work / "card.json").write_text(json.dumps(card, ensure_ascii=False, indent=2))
            mlflow.log_artifact(str(work / "model.onnx"), "model")
            mlflow.log_artifact(str(work / "card.json"), "model")
            source = f"{run.info.artifact_uri}/model"
        try:
            client.create_registered_model("sensor-ae")
        except Exception:
            pass
        mv = client.create_model_version("sensor-ae", source=source, run_id=run.info.run_id)
        t_mlflow = time.perf_counter()

        # OCI 아티팩트로 올린다
        zpw = sh("kubectl", "-n", "registry", "get", "secret", "zot-auth", "-o", "jsonpath={.data.password}")

        zpw = base64.b64decode(zpw).decode()
        ref = f"{ZOT}/{REPO}:{a.version}"
        out = sh(str(BIN / "oras"), "push", "--plain-http", "-u", "book", "-p", zpw, ref,
                 "--artifact-type", ARTIFACT_TYPE,
                 "--annotation", f"org.opencontainers.image.version={a.version}",
                 "--annotation", f"cl-al-ops.mlflow.run_id={run.info.run_id}",
                 "--annotation", f"cl-al-ops.mlflow.model_version={mv.version}",
                 "model.onnx:application/vnd.onnx.model",
                 "card.json:application/vnd.cl-al-ops.model.card.v1+json",
                 "--format", "json", cwd=work)
        digest = json.loads(out)["digest"]
        t_push = time.perf_counter()

        signed = False
        if not a.unsigned:
            # 투명성 로그·타임스탬프 서비스가 없는 signing config 로 서명한다(외부 Sigstore 에 기록하지 않는다)
            subprocess.run(
                [str(BIN / "cosign"), "sign", "-y", "--key", str(COSIGN_DIR / "cosign.key"),
                 "--signing-config", str(SIGNING_CONFIG), "--allow-http-registry",
                 "--registry-username", "book", "--registry-password", zpw, f"{ZOT}/{REPO}@{digest}"],
                env={**ENV, "COSIGN_PASSWORD": (COSIGN_DIR / "cosign.password").read_text().strip()},
                capture_output=True, text=True, check=True)
            signed = True
        t_sign = time.perf_counter()

        client.set_model_version_tag("sensor-ae", mv.version, "oci.ref", f"registry.cl-al-ops.local/{REPO}:{a.version}")
        client.set_model_version_tag("sensor-ae", mv.version, "oci.digest", digest)
        client.set_model_version_tag("sensor-ae", mv.version, "oci.signed", str(signed).lower())
    finally:
        pf.terminate()

    sizes = {p.name: p.stat().st_size for p in work.iterdir()}
    print("PUBLISH " + json.dumps({
        "version": a.version, "ref": f"registry.cl-al-ops.local/{REPO}:{a.version}", "digest": digest,
        "signed": signed, "mlflow_run_id": run.info.run_id, "mlflow_model_version": mv.version,
        "bytes": sizes, "metrics": metrics,
        "seconds": {"train": round(t_train - t_start, 2), "mlflow": round(t_mlflow - t_train, 2),
                    "push": round(t_push - t_mlflow, 2), "sign": round(t_sign - t_push, 2),
                    "total": round(time.perf_counter() - t_start, 2)},
    }))


if __name__ == "__main__":
    sys.exit(main())
