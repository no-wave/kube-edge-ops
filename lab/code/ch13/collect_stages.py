"""13장 단계 데이터 모으기 — 루프를 세 번 돌려 손상 종류마다 라벨을 모은다(엣지 선별 → Teacher·검수 → vision-labeled).

단계 s1 noise, s2 blur, s3 brightness. 두 사이트가 같은 종류를 본다
  카메라 1,600장(160초), START 0·1,600·3,200(단계마다 다른 영상, 카메라 순열 앞 4,800장 안), 강도 1→5(320장마다)
  쿼터 창당 10장(라벨을 단계당 약 320개 모은다)
각 단계의 검수 대기열이 빈 뒤 materialize Job 으로 S3 eurosat/labeled/<prefix>.npz 를 만든다
  lab/.venv/bin/python -u lab/code/ch13/collect_stages.py
결과: lab/results/ch13/stages.json
"""
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch11"))
import al_select_e2e as ase  # noqa: E402

OUT = ROOT / "results" / "ch13" / "stages.json"
IMAGE = "registry.cl-al-ops.local/apps/camera-sim:0.2.0@sha256:c21061c047b04dffb4fe1313e7c5bf604e8cd3c929c1f62be6ce353546669606"
STAGES = [("s1", "noise", 0), ("s2", "blur", 1600), ("s3", "brightness", 3200)]
FRAMES = 1600
QUOTA = {**ase.QUOTA, "per_window": 10}
CODE = ROOT / "code"


def start_cam(site: str, run: str, start: int, kind: str) -> str:
    sched = ",".join(f"{i * 320}:{kind}:{i + 1}" for i in range(5))
    env = {"SITE": site, "RUN": run, "SEED": ase.SEED[site], "FPS": ase.FPS, "FRAMES": FRAMES, "START": start, "SCHEDULE": sched}
    name = f"cam-{run}"
    pod = {"apiVersion": "v1", "kind": "Pod",
           "metadata": {"name": name, "namespace": "edge", "labels": {"app": "camera-sim", "run": run}},
           "spec": {"hostNetwork": True, "dnsPolicy": "Default", "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/site": site},
                    "tolerations": [{"key": "node-role.kubernetes.io/edge", "operator": "Exists", "effect": "NoSchedule"}],
                    "containers": [{"name": "sim", "image": IMAGE, "imagePullPolicy": "IfNotPresent",
                                    "env": [{"name": k, "value": str(v)} for k, v in env.items()]}]}}
    ase.kubectl("apply", "-f", "-", inp=json.dumps(pod))
    ase.kubectl("-n", "edge", "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=300s")
    return name


def code_configmap() -> None:
    cm = ase.kubectl("-n", "train-eval", "create", "configmap", "ch13-code",
                     f"--from-file={CODE / 'ch13' / 'materialize.py'}", f"--from-file={CODE / 'ch13' / 'train_cl.py'}",
                     f"--from-file={CODE / 'ch11' / 'train_student.py'}", f"--from-file={CODE / 'ch11' / 'corrupt.py'}",
                     "--dry-run=client", "-o", "json")
    ase.kubectl("apply", "-f", "-", inp=cm)


def materialize(prefix: str) -> dict:
    name = f"mat-{prefix}"[:63]
    job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": "train-eval"},
           "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": 86400, "template": {"spec": {
               "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/role": "central"},
               "containers": [{"name": "m", "image": "python:3.13-slim",
                               "command": ["sh", "-c", "pip -q install confluent-kafka==2.16.2 boto3==1.44.2 numpy==2.5.5 && "
                                           f"python -u /code/materialize.py --prefix {prefix}"],
                               "envFrom": [{"secretRef": {"name": "s3-credentials"}}],
                               "volumeMounts": [{"name": "code", "mountPath": "/code"}]}],
               "volumes": [{"name": "code", "configMap": {"name": "ch13-code"}}]}}}}
    ase.kubectl("-n", "train-eval", "delete", "job", name, "--ignore-not-found")
    ase.kubectl("apply", "-f", "-", inp=json.dumps(job))
    ase.kubectl("-n", "train-eval", "wait", "--for=condition=complete", f"job/{name}", "--timeout=900s")
    return ase.tagged(ase.kubectl("-n", "train-eval", "logs", f"job/{name}"), "RESULT")[-1]


def main() -> None:
    code_configmap()
    ase.set_quota(QUOTA)
    time.sleep(90)    # KubeEdge ConfigMap 볼륨 반영(11장 실측 76.9초)
    tag = time.strftime("c13-%H%M%S")
    res = {"tag": tag, "quota": QUOTA, "frames": FRAMES, "stages": []}
    for sid, kind, start in STAGES:
        prefix = f"{tag}-{sid}"
        since = ase.now_iso()
        t0 = time.time()
        pods = [start_cam(s, f"{prefix}-{s}", start, kind) for s in ase.SITES]
        ase.wait_done(pods, FRAMES / ase.FPS + 180)
        time.sleep(20)
        runs = {f"{prefix}-{s}" for s in ase.SITES}
        end = time.time() + 3600
        while time.time() < end:   # 검수 대기열이 빌 때까지
            text = ase.logs("hitl", "deploy/autolabel", None, since)
            ht = {(x["site"], x["seq"]) for x in ase.tagged(text, "HUMAN_TASK") if x["run"] in runs}
            hl = {(x["site"], x["seq"]) for x in ase.tagged(text, "HUMAN_LABEL") if x["run"] in runs}
            if ht <= hl:
                break
            time.sleep(15)
        text = ase.logs("hitl", "deploy/autolabel", None, since)
        auto = [x for x in ase.tagged(text, "AUTO") if x["run"] in runs]
        m = materialize(prefix)
        res["stages"].append({"stage": sid, "kind": kind, "start": start, "prefix": prefix, "auto": len(auto),
                              "human": len(ht), "loop_s": round(time.time() - t0, 1), "materialize": m})
        print(sid, res["stages"][-1], flush=True)
        OUT.parent.mkdir(parents=True, exist_ok=True)
        OUT.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    ase.set_quota(ase.QUOTA)


if __name__ == "__main__":
    main()
