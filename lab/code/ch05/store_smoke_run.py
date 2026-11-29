"""store_smoke.py 를 중앙 적재 앱 파드에서 돌리고 결과를 lab/results/ch05/store_smoke.json 에 쓴다. Mac 에서 실행한다."""
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results" / "ch05" / "store_smoke.json"
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}


def main() -> None:
    out = subprocess.run(
        ["kubectl", "-n", "data", "exec", "-i", "deploy/ingest", "--", "python", "-"],
        input=Path(__file__).with_name("store_smoke.py").read_text(), env=ENV,
        capture_output=True, text=True, check=True).stdout
    res = json.loads(next(l for l in out.splitlines() if l.startswith("STORE "))[6:])
    images = subprocess.run(
        ["kubectl", "-n", "data", "get", "pods", "-o", "jsonpath={range .items[*]}{.spec.containers[0].image}{'\\n'}{end}"],
        env=ENV, capture_output=True, text=True, check=True).stdout.split()
    result = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "client": "중앙 ingest 파드(같은 노드 server-0, 클러스터 내부망)",
        "images": sorted(set(images)),
        **res,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
