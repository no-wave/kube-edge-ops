"""4장 Kubeflow Trainer 확인 — TrainJob gpu-smoke 의 로그에서 결과 줄을 읽어 JSON 으로 남긴다.

먼저 lab/infra/h200/trainer/trainjob-gpu-smoke.yaml 을 적용하고 Complete 가 된 뒤 실행한다.
결과는 lab/results/ch04/trainjob_smoke.json 에 쓴다.
"""
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results" / "ch04" / "trainjob_smoke.json"
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}


def kubectl(*args: str) -> str:
    return subprocess.run(["kubectl", "-n", "train-eval", *args], env=ENV, capture_output=True, text=True, check=True).stdout


def main() -> None:
    tj = json.loads(kubectl("get", "trainjob", "gpu-smoke", "-o", "json"))
    state = next((c["type"] for c in tj["status"].get("conditions", []) if c["status"] == "True"), None)
    pod = json.loads(kubectl("get", "pods", "-l", "jobset.sigs.k8s.io/jobset-name=gpu-smoke", "-o", "json"))["items"][0]
    logs = kubectl("logs", pod["metadata"]["name"])
    line = next(l for l in logs.splitlines() if l.startswith("RESULT "))
    st = pod["status"]["containerStatuses"][0]["state"]["terminated"]
    started = datetime.fromisoformat(st["startedAt"].replace("Z", "+00:00"))
    finished = datetime.fromisoformat(st["finishedAt"].replace("Z", "+00:00"))
    result = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "trainer": "kubeflow/trainer v2.4.0",
        "runtime": tj["spec"]["runtimeRef"]["name"],
        "runtime_image": pod["spec"]["containers"][0]["image"],
        "node": pod["spec"]["nodeName"],
        "trainjob_state": state,
        "container_seconds": round((finished - started).total_seconds(), 1),
        **json.loads(line[len("RESULT "):]),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
