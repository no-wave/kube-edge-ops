"""10장 출고 컨트롤러 — 엣지가 올린 가중치 Δ 를 기준 모델에 합쳐 서명·출고하고, 노드 그룹 단위 canary 로 내보낸다.

서명 키가 Mac(~/.config/cl-al-ops)에만 있으므로 이 컨트롤러는 Mac 에서 돈다(클러스터에 키를 두지 않는다)
  Δ 수신   중앙 MQTT edge/+/updates/#(터널 11883)
  병합     기준 모델(Δ 의 base_digest)을 Zot 에서 받아 mu·W 에 Δ 를 더한다
  출고     6장과 같은 경로: MLflow 기록·등록 → ONNX → ORAS push → cosign 서명 → MLflow 태그
  canary   CANARY 그룹(site-a)에 먼저 커밋 → 엣지가 새 모델로 바뀐 것을 확인 → HEALTH_S 초 동안 오경보율을 본다
           최대 오경보율 ≤ HEALTHY_MAX 면 나머지 그룹(site-b)으로 승격, 아니면 canary 를 기준 모델로 되돌린다
  건강 지표 edge_select_alarm_ratio(8장 select, 최근 200건 중 점수 > 모델 카드 임계값 비율), 중앙 Prometheus(19090)에서 읽는다
사용(대기 모드):  lab/.venv/bin/python -u lab/code/ch10/release.py watch
"""
import base64
import json
import os
import queue
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
import numpy as np  # noqa: E402
import onnx  # noqa: E402
import paho.mqtt.client as mqtt  # noqa: E402
from onnx import numpy_helper  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch06"))
import fleet  # noqa: E402
import publish_model as pm  # noqa: E402

PROM = "http://127.0.0.1:19090"
MQTT_HOST, MQTT_PORT = "127.0.0.1", 11883
REG = "registry.cl-al-ops.local"
CANARY, REST = ["site-a"], ["site-b"]
HEALTH_S = float(os.environ.get("HEALTH_S", "30"))
SETTLE_S = float(os.environ.get("SETTLE_S", "10"))      # 모델 교체 뒤 오경보율 창(200건 = 10초)이 찰 때까지
HEALTHY_MAX = float(os.environ.get("HEALTHY_MAX", "0.05"))
UNHEALTHY_FAST = float(os.environ.get("UNHEALTHY_FAST", "0.3"))   # 이 값을 넘으면 창을 다 보지 않고 바로 되돌린다


def prom(query: str) -> list:
    url = f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": query})
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read())["data"]["result"]


def subscribe_updates() -> "queue.Queue[dict]":
    """중앙 MQTT 의 Δ 를 받아 큐에 넣는다. 받은 Mac 시각(recv_mac_ns)을 붙인다.
    client id 는 호출마다 다르게 한다. 같은 id 의 클라이언트가 둘이면 브로커가 서로 연결을 빼앗아 그 사이 메시지가 빠진다"""
    q: queue.Queue = queue.Queue()

    def on_message(c, u, msg):
        b = json.loads(msg.payload)
        b["recv_mac_ns"] = time.time_ns()
        b["_bytes"] = len(msg.payload)
        b["_topic"] = msg.topic
        q.put(b)

    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"release-{os.getpid()}-{time.time_ns()}", protocol=mqtt.MQTTv311)
    c.on_message = on_message
    c.on_connect = lambda c, u, f, rc, p: c.subscribe("edge/+/updates/#", qos=1)
    c.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
    c.loop_start()
    return q


def pull_base(digest: str) -> dict:
    """엣지의 디렉터리 이름(sha256_<hex>)이나 sha256:<hex> 로 기준 모델을 받는다."""
    digest = digest.replace("sha256_", "sha256:")
    out = Path(tempfile.mkdtemp(prefix="base-"))
    pm.sh(str(pm.BIN / "oras"), "pull", "--plain-http", f"{pm.ZOT}/{pm.REPO}@{digest}", "-o", str(out))
    m = onnx.load(str(out / "model.onnx"))
    init = {t.name: numpy_helper.to_array(t) for t in m.graph.initializer}
    return {"digest": digest, "mu": init["mu"].astype(np.float64), "W": init["W"].astype(np.float64),
            "card": json.loads((out / "card.json").read_text())}


def score(x: np.ndarray, mu: np.ndarray, w: np.ndarray) -> np.ndarray:
    xc = x - mu
    return ((xc - xc @ w @ w.T) ** 2).mean(1)


def merge(base: dict, delta: dict, corrupt: float | None = None) -> tuple[np.ndarray, np.ndarray]:
    dmu, dw = np.asarray(delta["delta"]["mu"]), np.asarray(delta["delta"]["W"])
    if corrupt is not None:      # 되돌림 시험용: Δmu 를 거꾸로·크게 넣은 나쁜 후보
        dmu = dmu * corrupt
    return base["mu"] + dmu, base["W"] + dw


def offline_eval(base: dict, mu: np.ndarray, w: np.ndarray, shift: dict) -> dict:
    """중앙에서 합성 신호로 본 옛 분포(드리프트 전)·새 분포(드리프트 뒤) 오경보율. BWT 는 옛 분포 정확도(1-오경보율) 변화다."""
    thr = base["card"]["threshold"]
    old = pm.synth(6000, 4242).astype(np.float64)
    new = old.copy()
    new[:, shift["channels"]] += shift["mag"]
    r = {}
    for name, x in (("old", old), ("new", new)):
        r[name] = {"base": round(float((score(x, base["mu"], base["W"]) > thr).mean()), 4),
                   "candidate": round(float((score(x, mu, w) > thr).mean()), 4)}
    r["bwt"] = round((1 - r["old"]["candidate"]) - (1 - r["old"]["base"]), 4)
    return r


def publish(version: str, mu: np.ndarray, w: np.ndarray, base: dict, delta: dict, signed: bool = True) -> dict:
    """6장 publish_model 과 같은 경로로 출고한다. 모델 카드 임계값은 기준 모델 것을 잇는다."""
    import mlflow
    from mlflow.tracking import MlflowClient
    t0 = time.perf_counter()
    work = Path(tempfile.mkdtemp(prefix="publish10-"))
    pm.build_onnx(mu.astype(np.float32), w.astype(np.float32), work / "model.onnx")
    env = pm.ENV
    pf = subprocess.Popen(["kubectl", "-n", "registry", "port-forward", "svc/mlflow", f"{pm.MLFLOW_PORT}:5000"],
                          env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(3)
        mlflow.set_tracking_uri(f"http://127.0.0.1:{pm.MLFLOW_PORT}")
        mlflow.set_experiment("ch10-edge-retrain")
        client = MlflowClient()
        with mlflow.start_run(run_name=f"sensor-ae-{version}") as run:
            mlflow.log_params({"base_digest": base["digest"], "source_site": delta["site"], "source_run": delta["run"],
                               "labels_used": delta["labels_used"], "rows": delta["rows"]})
            mlflow.log_metrics({"edge_alarm_before": delta["eval"]["before"]["alarm_ratio"],
                                "edge_alarm_after": delta["eval"]["after"]["alarm_ratio"]})
            card = {**base["card"], "version": version, "mlflow_run_id": run.info.run_id,
                    "parent": base["digest"], "source": {"site": delta["site"], "run": delta["run"]}}
            (work / "card.json").write_text(json.dumps(card, ensure_ascii=False, indent=2))
            mlflow.log_artifact(str(work / "model.onnx"), "model")
            mlflow.log_artifact(str(work / "card.json"), "model")
            source = f"{run.info.artifact_uri}/model"
        mv = client.create_model_version("sensor-ae", source=source, run_id=run.info.run_id)
        t_ml = time.perf_counter()
        zpw = base64.b64decode(pm.sh("kubectl", "-n", "registry", "get", "secret", "zot-auth", "-o",
                                     "jsonpath={.data.password}")).decode()
        out = pm.sh(str(pm.BIN / "oras"), "push", "--plain-http", "-u", "book", "-p", zpw, f"{pm.ZOT}/{pm.REPO}:{version}",
                    "--artifact-type", pm.ARTIFACT_TYPE,
                    "--annotation", f"org.opencontainers.image.version={version}",
                    "--annotation", f"cl-al-ops.parent={base['digest']}",
                    "model.onnx:application/vnd.onnx.model",
                    "card.json:application/vnd.cl-al-ops.model.card.v1+json", "--format", "json", cwd=work)
        digest = json.loads(out)["digest"]
        t_push = time.perf_counter()
        if signed:
            subprocess.run([str(pm.BIN / "cosign"), "sign", "-y", "--key", str(pm.COSIGN_DIR / "cosign.key"),
                            "--signing-config", str(pm.SIGNING_CONFIG), "--allow-http-registry",
                            "--registry-username", "book", "--registry-password", zpw, f"{pm.ZOT}/{pm.REPO}@{digest}"],
                           env={**env, "COSIGN_PASSWORD": (pm.COSIGN_DIR / "cosign.password").read_text().strip()},
                           capture_output=True, text=True, check=True)
        t_sign = time.perf_counter()
        client.set_model_version_tag("sensor-ae", mv.version, "oci.ref", f"{REG}/{pm.REPO}:{version}")
        client.set_model_version_tag("sensor-ae", mv.version, "oci.digest", digest)
    finally:
        pf.terminate()
    return {"version": version, "digest": digest, "ref": f"{pm.REPO}:{version}@{digest}",
            "mlflow_model_version": mv.version,
            "seconds": {"mlflow": round(t_ml - t0, 2), "push": round(t_push - t_ml, 2), "sign": round(t_sign - t_push, 2),
                        "total": round(t_sign - t0, 2)}}


def model_dir_name(digest: str) -> str:
    return digest.replace("sha256:", "sha256_")


def wait_switched(site: str, digest: str, timeout: float = 180) -> float | None:
    """엣지 select 가 새 모델을 쓰기 시작한 것을 중앙 Prometheus 에서 처음 본 Mac 시각."""
    q = f'edge_select_model_info{{site="{site}",digest="{model_dir_name(digest)}"}} == 1'
    end = time.time() + timeout
    while time.time() < end:
        try:
            if prom(q):
                return time.time()
        except OSError:
            pass
        time.sleep(1)
    return None


def current_ref(site: str) -> str:
    k = fleet.FLEET / "apps" / "edge-model" / "overlays" / site / "kustomization.yaml"
    return next(l.split("MODEL_REF=")[1].strip() for l in k.read_text().splitlines() if "MODEL_REF=" in l)


def set_sites(sites: list[str], ref: str) -> dict:
    """여러 사이트의 MODEL_REF 를 한 커밋으로 바꾼다."""
    for s in sites:
        k = fleet.FLEET / "apps" / "edge-model" / "overlays" / s / "kustomization.yaml"
        lines = [(l.split("MODEL_REF=")[0] + "MODEL_REF=" + ref) if "MODEL_REF=" in l else l for l in k.read_text().splitlines()]
        k.write_text("\n".join(lines) + "\n")
    return fleet.sync(f"{','.join(sites)}: 모델 {ref}")


def watch_health(sites: list[str], run_of: dict, seconds: float) -> dict:
    """SETTLE_S 를 기다린 뒤 seconds 동안 2초마다 사이트별 오경보율을 읽는다. UNHEALTHY_FAST 를 넘으면 바로 끝낸다."""
    time.sleep(SETTLE_S)
    samples = {s: [] for s in sites}
    end = time.time() + seconds
    while time.time() < end:
        for s in sites:
            r = prom(f'max(edge_select_alarm_ratio{{site="{s}",run=~"{run_of[s]}"}})')
            if r:
                samples[s].append(round(float(r[0]["value"][1]), 4))
        if any(v and v[-1] > UNHEALTHY_FAST for v in samples.values()):
            break
        time.sleep(2)
    worst = max((max(v) for v in samples.values() if v), default=None)
    return {"samples": samples, "max": worst, "healthy": worst is not None and worst <= HEALTHY_MAX}


def canary(pub: dict, base_ref: str, run_of: dict) -> dict:
    """canary 그룹에 먼저 내보내고, 건강하면 나머지로 승격, 아니면 되돌린다. 각 단계의 Mac 시각을 남긴다."""
    t = {"canary_commit_start": time.time()}
    c = set_sites(CANARY, pub["ref"])
    t["canary_pushed"] = c.get("pushed_ns", 0) / 1e9
    t["canary_switched"] = min(filter(None, [wait_switched(s, pub["digest"]) for s in CANARY]), default=None)
    h = watch_health(CANARY, run_of, HEALTH_S)
    t["canary_decided"] = time.time()
    res = {"canary_health": h, "promoted": h["healthy"]}
    if h["healthy"]:
        p = set_sites(REST, pub["ref"])
        t["rest_pushed"] = p.get("pushed_ns", 0) / 1e9
        t["rest_switched"] = min(filter(None, [wait_switched(s, pub["digest"]) for s in REST]), default=None)
        res["rest_health"] = watch_health(REST, run_of, HEALTH_S)
        t["rest_observed"] = time.time()
    else:
        base_digest = base_ref.split("@")[1]
        r = set_sites(CANARY, base_ref)
        t["rollback_pushed"] = r.get("pushed_ns", 0) / 1e9
        t["rollback_switched"] = min(filter(None, [wait_switched(s, base_digest) for s in CANARY]), default=None)
    res["mac_times"] = t
    return res


def main() -> None:
    if sys.argv[1:2] != ["watch"]:
        raise SystemExit(__doc__)
    q = subscribe_updates()
    print("대기: edge/+/updates/#", flush=True)
    while True:
        d = q.get()
        base_ref = current_ref(CANARY[0])
        base = pull_base(d["base_digest"])
        mu, w = merge(base, d)
        pub = publish(f"edge-{time.strftime('%Y%m%d%H%M%S')}", mu, w, base, d)
        print("PUBLISH " + json.dumps(pub), flush=True)
        # 대기 모드는 Δ 를 낸 실행만 안다. 다른 사이트는 실행 이름을 몰라 정규식으로 본다(오래된 실행의 값이 섞일 수 있다)
        res = canary(pub, base_ref, {s: (d["run"] if s == d["site"] else ".+") for s in CANARY + REST})
        print("CANARY " + json.dumps(res, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
