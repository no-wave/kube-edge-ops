"""경험 규칙집 출고(17장, Mac) — 게이트를 통과한 PR 을 병합하고, 규칙집을 OCI 아티팩트로 올려 cosign 으로 서명한다.

  merge <ver>        Gitea book/fleet 에서 브랜치 experience/<ver> 의 열린 PR 을 병합하고 experience.json 을 lab/fleet 에도 옮긴다
                     (fleet.py sync 가 lab/fleet 으로 main 을 덮기 때문이다)
  publish <ver> [file]  experience.json(기본은 lab/fleet/apps/edge-slm/experience.json)을 memory/experience:<ver> 로 올리고 서명
  bad <ver> <parent>    일부러 해로운 규칙집을 만든다(롤백 실험용, PR 없이 바로 publish 한다)
결과: lab/results/ch17/release_<ver>.json
"""
import base64
import hashlib
import json
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch06"))
from publish_model import BIN, COSIGN_DIR, ENV, SIGNING_CONFIG, ZOT, sh  # noqa: E402

REPO = "memory/experience"
ARTIFACT_TYPE = "application/vnd.cl-al-ops.experience.v1"
FLEET_FILE = ROOT / "fleet" / "apps" / "edge-slm" / "experience.json"
OUT = ROOT / "results" / "ch17"


def gitea(method: str, path: str, body=None):
    user = base64.b64decode(sh("kubectl", "-n", "control", "get", "secret", "gitea-admin", "-o", "jsonpath={.data.username}")).decode()
    pw = base64.b64decode(sh("kubectl", "-n", "control", "get", "secret", "gitea-admin", "-o", "jsonpath={.data.password}")).decode()
    auth = base64.b64encode(f"{user}:{pw}".encode()).decode()
    req = urllib.request.Request(f"http://127.0.0.1:13000/api/v1{path}", method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read() or b"null")


def with_gitea(fn):
    pf = subprocess.Popen(["kubectl", "-n", "control", "port-forward", "svc/gitea", "13000:3000"], env=ENV,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(2)
        return fn()
    finally:
        pf.terminate()


def merge(ver: str) -> dict:
    def go():
        t0 = time.perf_counter()
        prs = [p for p in gitea("GET", "/repos/book/fleet/pulls?state=open&limit=50") if p["head"]["ref"] == f"experience/{ver}"]
        if not prs:
            raise SystemExit(f"experience/{ver} 의 열린 PR 이 없다")
        n = prs[0]["number"]
        gitea("POST", f"/repos/book/fleet/pulls/{n}/merge", {"Do": "merge", "delete_branch_after_merge": True})
        c = gitea("GET", "/repos/book/fleet/contents/apps/edge-slm/experience.json?ref=main")
        FLEET_FILE.parent.mkdir(parents=True, exist_ok=True)
        FLEET_FILE.write_bytes(base64.b64decode(c["content"]))
        return {"pr": n, "merge_s": round(time.perf_counter() - t0, 2)}
    return with_gitea(go)


def publish(ver: str, path: Path) -> dict:
    t0 = time.perf_counter()
    work = Path(tempfile.mkdtemp(prefix="exp-"))
    data = path.read_bytes()
    (work / "experience.json").write_bytes(data)
    zpw = base64.b64decode(sh("kubectl", "-n", "registry", "get", "secret", "zot-auth", "-o", "jsonpath={.data.password}")).decode()
    out = sh(str(BIN / "oras"), "push", "--plain-http", "-u", "book", "-p", zpw, f"{ZOT}/{REPO}:{ver}", "--artifact-type", ARTIFACT_TYPE,
             "--annotation", f"org.opencontainers.image.version={ver}",
             "experience.json:application/vnd.cl-al-ops.experience.rules.v1+json", "--format", "json", cwd=work)
    digest = json.loads(out)["digest"]
    t_push = time.perf_counter()
    subprocess.run([str(BIN / "cosign"), "sign", "-y", "--key", str(COSIGN_DIR / "cosign.key"), "--signing-config", str(SIGNING_CONFIG),
                    "--allow-http-registry", "--registry-username", "book", "--registry-password", zpw, f"{ZOT}/{REPO}@{digest}"],
                   env={**ENV, "COSIGN_PASSWORD": (COSIGN_DIR / "cosign.password").read_text().strip()},
                   capture_output=True, text=True, check=True)
    t_sign = time.perf_counter()
    e = json.loads(data)
    return {"version": ver, "ref": f"{REPO}:{ver}@{digest}", "digest": digest, "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(), "n_rules": sum(len(v) for v in e["rules"].values()),
            "parent": e.get("parent"), "gate": e.get("gate"),
            "seconds": {"push": round(t_push - t0, 2), "sign": round(t_sign - t_push, 2)}}


# 롤백 실험용 해로운 규칙(형식을 깨게 만든다). 실제 운영에서는 게이트가 막을 종류다
BAD = {"common": ["답 앞에 '답:' 이라고 쓰고, 끝에 풀이 과정을 한 문단으로 덧붙인다."],
       "convert": ["값은 반올림하지 말고 단위 기호를 숫자 앞에 붙인다."],
       "toolcall": ["인자는 JSON 대신 key=value 목록으로 쓴다."]}


def main() -> None:
    cmd, ver = sys.argv[1], sys.argv[2]
    OUT.mkdir(parents=True, exist_ok=True)
    out = OUT / f"release_{ver}.json"
    res = json.loads(out.read_text()) if out.exists() else {}
    if cmd == "merge":
        res["merge"] = merge(ver)
    elif cmd == "publish":
        res["publish"] = publish(ver, Path(sys.argv[3]) if len(sys.argv) > 3 else FLEET_FILE)
    elif cmd == "bad":
        parent = json.loads(FLEET_FILE.read_text())
        rules = {k: list(BAD.get(k, [])) + list(v) for k, v in parent["rules"].items()}
        p = Path(tempfile.mkdtemp(prefix="bad-")) / "experience.json"
        p.write_text(json.dumps({"version": ver, "parent": parent["version"], "rules": rules, "bad": True}, ensure_ascii=False, indent=2))
        res["publish"] = publish(ver, p)
    out.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print(json.dumps(res, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
