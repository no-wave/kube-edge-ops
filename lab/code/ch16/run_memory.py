"""16장 실행기(Mac) — memory_eval.py 를 train-eval Job(이미지 cl-al-ops/judge:0.1.0)으로 띄우고 RESULT 줄을 받는다.

  lab/.venv/bin/python -u lab/code/ch16/run_memory.py --out memory_eval.json -- --n 600 --round 50
  (-- 뒤 인자는 memory_eval.py 로 넘긴다. --out 을 주지 않으면 저장하지 않는다)
"""
import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}


def kubectl(*args: str, inp: str | None = None, check: bool = True) -> str:
    return subprocess.run(["kubectl", "-n", "train-eval", *args], env=ENV, input=inp, text=True, capture_output=True,
                          check=check).stdout


def run(script: str, args: list[str], name: str, timeout: float = 14400, extra: tuple[str, ...] = ()) -> dict:
    code = ROOT / "code" / Path(script).parent.name / Path(script).name
    files = [code] + [ROOT / "code" / e for e in extra]
    cm = kubectl("create", "configmap", f"{name}-code", *[f"--from-file={f}" for f in files], "--dry-run=client", "-o", "json")
    kubectl("apply", "-f", "-", inp=cm)
    job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": "train-eval"},
           "spec": {"backoffLimit": 0, "ttlSecondsAfterFinished": 86400, "template": {"spec": {
               "restartPolicy": "Never", "nodeSelector": {"cl-al-ops/role": "central"}, "enableServiceLinks": False,
               "containers": [{"name": "run", "image": "cl-al-ops/judge:0.1.0", "imagePullPolicy": "Never",
                               "env": [{"name": "PYTHONPATH", "value": "/code:/app"}] + [
                                   {"name": k, "value": v} for k, v in (e.split("=", 1) for e in os.environ.get("JOB_ENV", "").split(",") if e)],
                               "command": ["python", "-u", f"/code/{code.name}", *args],
                               "volumeMounts": [{"name": "code", "mountPath": "/code"}]}],
               "volumes": [{"name": "code", "configMap": {"name": f"{name}-code"}}]}}}}
    kubectl("delete", "job", name, "--ignore-not-found", "--wait=true")
    kubectl("apply", "-f", "-", inp=json.dumps(job))
    t0 = time.time()
    while True:
        st = json.loads(kubectl("get", "job", name, "-o", "json"))["status"]
        if st.get("succeeded") or st.get("failed"):
            break
        if time.time() - t0 > timeout:
            raise TimeoutError(name)
        time.sleep(10)
    logs = kubectl("logs", f"job/{name}", "--tail=-1")
    line = next((l for l in reversed(logs.splitlines()) if l.startswith("RESULT ")), None)
    if line is None:
        raise RuntimeError(logs[-3000:])
    res = json.loads(line[7:])
    res["job"] = name
    res["job_wall_s"] = round(time.time() - t0, 1)
    return res


if __name__ == "__main__":
    argv = sys.argv[1:]
    rest = argv[argv.index("--") + 1:] if "--" in argv else []
    ap = argparse.ArgumentParser()
    ap.add_argument("--script", default="ch16/memory_eval.py")
    ap.add_argument("--name", default="mem16")
    ap.add_argument("--out")
    ap.add_argument("--extra", nargs="*", default=[])        # 함께 넣을 코드(예: ch16/memory_eval.py)
    a = ap.parse_args(argv[:argv.index("--")] if "--" in argv else argv)
    res = run(a.script, rest, a.name, extra=tuple(a.extra))
    if a.out:
        p = ROOT / "results" / Path(a.script).parent.name / a.out
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print(json.dumps(res.get("summary", res), ensure_ascii=False, indent=1)[:4000])
