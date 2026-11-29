"""fleet 저장소 도우미 — lab/fleet 을 클러스터 안 Gitea(book/fleet)에 커밋·push 한다.

Mac 에서 실행한다. Gitea 는 port-forward(127.0.0.1:13000)로 붙고, 비밀번호는 Secret control/gitea-admin 에서 읽어
HTTP 헤더로만 넘긴다(파일·원격 URL 에 남기지 않는다).
  python lab/code/ch06/fleet.py bootstrap                     처음 push + Argo CD Application 적용
  python lab/code/ch06/fleet.py set-model site-a models/sensor-ae:2
  python lab/code/ch06/fleet.py sync "메시지"
"""
import base64
import contextlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FLEET = ROOT / "fleet"
ENV = {**os.environ, "KUBECONFIG": os.path.expanduser("~/.kube/cl-al-ops.yaml")}
PORT = 13000
URL = f"http://127.0.0.1:{PORT}/book/fleet.git"


def kubectl(*args: str, **kw) -> str:
    return subprocess.run(["kubectl", *args], env=ENV, capture_output=True, text=True, check=True, **kw).stdout


@contextlib.contextmanager
def gitea():
    pf = subprocess.Popen(["kubectl", "-n", "control", "port-forward", "svc/gitea", f"{PORT}:3000"],
                          env=ENV, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(2.5)
        pw = base64.b64decode(kubectl("-n", "control", "get", "secret", "gitea-admin", "-o",
                                      "jsonpath={.data.password}")).decode()
        auth = base64.b64encode(f"book:{pw}".encode()).decode()
        yield ["git", "-c", f"http.extraHeader=Authorization: Basic {auth}"]
    finally:
        pf.terminate()


def sync(message: str) -> dict:
    """lab/fleet 을 그대로 main 에 반영한다. 바뀐 것이 없으면 커밋하지 않는다."""
    with gitea() as git:
        work = Path(tempfile.mkdtemp(prefix="fleet-"))
        r = subprocess.run([*git, "clone", "-q", URL, str(work)], capture_output=True, text=True)
        if r.returncode != 0:
            raise SystemExit(r.stderr)
        for p in work.iterdir():
            if p.name != ".git":
                shutil.rmtree(p) if p.is_dir() else p.unlink()
        shutil.copytree(FLEET, work, dirs_exist_ok=True)
        g = ["git", "-C", str(work), "-c", "user.name=cl-al-ops", "-c", "user.email=book@cl-al-ops.local"]
        subprocess.run([*g, "add", "-A"], check=True)
        if subprocess.run([*g, "diff", "--cached", "--quiet"]).returncode == 0:
            sha = subprocess.run([*g, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
            shutil.rmtree(work)
            return {"changed": False, "commit": sha}
        subprocess.run([*g, "commit", "-q", "-m", message], check=True)
        sha = subprocess.run([*g, "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()
        t_push0 = time.time_ns()
        subprocess.run([*git, "-C", str(work), "push", "-q", "origin", "HEAD:main"], check=True)
        t_push = time.time_ns()
        shutil.rmtree(work)
        return {"changed": True, "commit": sha, "push_start_ns": t_push0, "pushed_ns": t_push}


def set_model(site: str, ref: str) -> dict:
    k = FLEET / "apps" / "edge-model" / "overlays" / site / "kustomization.yaml"
    text = re.sub(r"MODEL_REF=\S+", f"MODEL_REF={ref}", k.read_text())
    k.write_text(text)
    return sync(f"{site}: 모델 {ref}")


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "bootstrap":
        out = sync("fleet 초기 구성: 엣지 모델 에이전트")
        kubectl("apply", "-f", str(FLEET / "argocd" / "edge-model.yaml"))
    elif cmd == "set-model":
        out = set_model(sys.argv[2], sys.argv[3])
    elif cmd == "sync":
        out = sync(sys.argv[2] if len(sys.argv) > 2 else "fleet 갱신")
    else:
        raise SystemExit(__doc__)
    print("FLEET " + json.dumps(out))


if __name__ == "__main__":
    main()
