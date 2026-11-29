"""재학습 워크플로 단계(13장) — Argo WorkflowTemplate vision-retrain 의 세 단계가 이 파일을 부른다.

  train  Kubeflow Trainer TrainJob(train_cl.py step)을 만들고 끝날 때까지 기다린다(쿠버네티스 API, 워크플로 SA 토큰)
  gate   후보 metrics(S3)의 영역별 변화로 망각 게이트를 판정한다
           통과: 새 영역(new_kind) 정확도 변화 ≥ MIN_GAIN, 그 밖의 모든 영역 변화 ≥ −EPS
         /tmp/gate.json 에 결과를 쓰고(워크플로 출력 매개변수) GATE 한 줄을 찍는다
  pr     통과한 후보를 fleet 저장소(Gitea book/fleet)의 apps/edge-vision/candidate.json 으로 올리는 PR 을 연다
           브랜치 retrain/<tag>. 서명·엣지 출고는 Mac 출고 컨트롤러가 PR 을 보고 한다(서명 키는 Mac 에만 있다, 14장)
표준 라이브러리 + boto3 만 쓴다
"""
import base64
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.request

NS = os.environ.get("NAMESPACE", "train-eval")
API = "https://kubernetes.default.svc"
SA = "/var/run/secrets/kubernetes.io/serviceaccount"
GITEA = os.environ.get("GITEA_URL", "http://gitea.control.svc:3000")
EPS = float(os.environ.get("EPS", "0.01"))
MIN_GAIN = float(os.environ.get("MIN_GAIN", "0.02"))
TRAIN_IMAGE = "pytorch/pytorch:2.15.0-cuda13.4-cudnn9-runtime"


def trainjob(name: str, args: list[str]) -> dict:
    """train_cl.py 를 GPU 노드 하나에서 돌리는 TrainJob. 코드는 ConfigMap ch13-code, S3 키는 Secret s3-credentials."""
    cmd = ("pip -q install --target /tmp/py boto3==1.44.2 onnx==1.23.2 && PYTHONPATH=/tmp/py python -u /code/train_cl.py "
           + " ".join(args))
    env = [{"name": k, "valueFrom": {"secretKeyRef": {"name": "s3-credentials", "key": k}}}
           for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")]
    pod = {"nodeSelector": {"cl-al-ops/role": "gpu"},
           "tolerations": [{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"}],
           "volumes": [{"name": "code", "configMap": {"name": "ch13-code"}}],
           "containers": [{"name": "node", "volumeMounts": [{"name": "code", "mountPath": "/code"}]}]}
    return {"apiVersion": "trainer.kubeflow.org/v1alpha1", "kind": "TrainJob", "metadata": {"name": name, "namespace": NS},
            "spec": {"runtimeRef": {"name": "torch-distributed"},
                     "trainer": {"numNodes": 1, "image": TRAIN_IMAGE, "command": ["sh", "-c", cmd], "env": env,
                                 "resourcesPerNode": {"limits": {"nvidia.com/gpu": 1, "memory": "16Gi"}}},
                     "runtimePatches": [{"manager": "cl-al-ops.local/book", "trainingRuntimeSpec": {"template": {"spec": {
                         "replicatedJobs": [{"name": "node", "template": {"spec": {"template": {"spec": pod}}}}]}}}}]}}


def k8s(method: str, path: str, body=None):
    token = open(f"{SA}/token").read()
    ctx = ssl.create_default_context(cafile=f"{SA}/ca.crt")
    req = urllib.request.Request(API + path, method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, context=ctx, timeout=30) as r:
        return json.loads(r.read())


def s3():
    import boto3
    return boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3.data.svc:8333"))


def cmd_train(tag: str, init: str, new: str, buffer: str, method: str) -> None:
    name = f"cl-{tag}"[:63]
    args = ["step", "--tag", tag, "--init", init, "--new", new, "--method", method]
    if buffer.strip():
        args += ["--buffer", *buffer.split()]
    t0 = time.time()
    k8s("POST", f"/apis/trainer.kubeflow.org/v1alpha1/namespaces/{NS}/trainjobs", trainjob(name, args))
    while True:
        st = k8s("GET", f"/apis/trainer.kubeflow.org/v1alpha1/namespaces/{NS}/trainjobs/{name}").get("status", {})
        conds = {c["type"]: c["status"] for c in st.get("conditions", [])}
        if conds.get("Complete") == "True":
            break
        if conds.get("Failed") == "True":
            raise SystemExit(f"TrainJob 실패: {st}")
        time.sleep(5)
    print("TRAIN " + json.dumps({"tag": tag, "trainjob": name, "wall_s": round(time.time() - t0, 1), "t_ns": time.time_ns()}), flush=True)


def cmd_gate(tag: str) -> None:
    m = json.loads(s3().get_object(Bucket="datasets", Key=f"eurosat/models/cl-{tag}/metrics.json")["Body"].read())
    new = m["new_kind"]
    fails = [d for d, v in m["delta"].items() if d != new and v < -EPS]
    ok = m["delta"][new] >= MIN_GAIN and not fails
    res = {"tag": tag, "method": m["method"], "new_kind": new, "delta": m["delta"], "after": m["after"], "eps": EPS,
           "min_gain": MIN_GAIN, "forgot": fails, "passed": ok, "t_ns": time.time_ns()}
    open("/tmp/gate.json", "w").write("true" if ok else "false")
    print("GATE " + json.dumps(res), flush=True)


def gitea(method: str, path: str, body=None):
    auth = base64.b64encode(f"{os.environ['GITEA_USER']}:{os.environ['GITEA_PASSWORD']}".encode()).decode()
    req = urllib.request.Request(f"{GITEA}/api/v1{path}", method=method, data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read() or b"null")


def cmd_pr(tag: str) -> None:
    m = json.loads(s3().get_object(Bucket="datasets", Key=f"eurosat/models/cl-{tag}/metrics.json")["Body"].read())
    path = "apps/edge-vision/candidate.json"
    body = {"tag": tag, "model_onnx": m["model_onnx"], "model_pt": m["model_pt"], "method": m["method"],
            "new_kind": m["new_kind"], "after": m["after"], "delta": m["delta"], "created_t_ns": time.time_ns()}
    content = base64.b64encode((json.dumps(body, ensure_ascii=False, indent=2) + "\n").encode()).decode()
    branch = f"retrain/{tag}"
    try:
        cur = gitea("GET", f"/repos/book/fleet/contents/{path}?ref=main")
        gitea("PUT", f"/repos/book/fleet/contents/{path}", {"content": content, "sha": cur["sha"], "branch": "main",
                                                              "new_branch": branch, "message": f"재학습 후보 {tag}"})
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
        gitea("POST", f"/repos/book/fleet/contents/{path}", {"content": content, "branch": "main", "new_branch": branch,
                                                               "message": f"재학습 후보 {tag}"})
    delta = ", ".join(f"{d} {v:+.4f}" for d, v in m["delta"].items())
    pr = gitea("POST", "/repos/book/fleet/pulls", {
        "head": branch, "base": "main", "title": f"엣지 비전 후보 {tag}({m['new_kind']} 학습, 게이트 통과)",
        "body": f"망각 게이트 통과(EPS {EPS}, MIN_GAIN {MIN_GAIN}).\n영역별 변화: {delta}\n모델: s3://datasets/{m['model_onnx']}\n"
                "서명·엣지 출고는 Mac 출고 컨트롤러가 한다."})
    print("PR " + json.dumps({"tag": tag, "number": pr["number"], "branch": branch, "t_ns": time.time_ns()}), flush=True)


if __name__ == "__main__":
    c = sys.argv[1]
    if c == "train":
        cmd_train(*sys.argv[2:7])
    elif c == "gate":
        cmd_gate(sys.argv[2])
    elif c == "pr":
        cmd_pr(sys.argv[2])
