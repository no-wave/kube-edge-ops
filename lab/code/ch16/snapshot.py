"""메모리 스냅샷 출고(16장, Mac) — Qdrant 컬렉션의 사례를 JSON 하나로 떠서 OCI 아티팩트로 올리고 cosign 으로 서명한다.

스냅샷에는 벡터를 싣지 않는다(엣지가 같은 해시 임베딩으로 다시 만든다). gold_ok(측정용)는 빼고 싣는다
  lab/.venv/bin/python lab/code/ch16/snapshot.py --collection fewshot-critique-s0 --tag m16-s0
전제: 터널(15000). Qdrant 는 port-forward(16333)로 붙는다
결과: lab/results/ch16/snapshot_<tag>.json
"""
import argparse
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

REPO = "memory/fewshot"
ARTIFACT_TYPE = "application/vnd.cl-al-ops.memory.v1"
KEEP = ("kind", "input", "answer", "wrong", "critique", "source", "task_id")


def scroll(port: int, coll: str) -> list[dict]:
    out, off = [], None
    while True:
        body = json.dumps({"limit": 256, "offset": off, "with_payload": True}).encode()
        req = urllib.request.Request(f"http://127.0.0.1:{port}/collections/{coll}/points/scroll", data=body,
                                     headers={"Content-Type": "application/json"})
        r = json.load(urllib.request.urlopen(req, timeout=30))["result"]
        out += [{k: p["payload"][k] for k in KEEP if k in p["payload"]} for p in r["points"]]
        off = r.get("next_page_offset")
        if off is None:
            return out


def publish(items: list[dict], tag: str, meta: dict) -> dict:
    t0 = time.perf_counter()
    work = Path(tempfile.mkdtemp(prefix="mem-"))
    snap = {"meta": {"tag": tag, **meta, "items": len(items)}, "items": items}
    (work / "memory.json").write_text(json.dumps(snap, ensure_ascii=False))
    zpw = base64.b64decode(sh("kubectl", "-n", "registry", "get", "secret", "zot-auth", "-o", "jsonpath={.data.password}")).decode()
    out = sh(str(BIN / "oras"), "push", "--plain-http", "-u", "book", "-p", zpw, f"{ZOT}/{REPO}:{tag}", "--artifact-type", ARTIFACT_TYPE,
             "--annotation", f"org.opencontainers.image.version={tag}", "memory.json:application/vnd.cl-al-ops.memory.snapshot.v1+json",
             "--format", "json", cwd=work)
    digest = json.loads(out)["digest"]
    t_push = time.perf_counter()
    subprocess.run([str(BIN / "cosign"), "sign", "-y", "--key", str(COSIGN_DIR / "cosign.key"), "--signing-config", str(SIGNING_CONFIG),
                    "--allow-http-registry", "--registry-username", "book", "--registry-password", zpw, f"{ZOT}/{REPO}@{digest}"],
                   env={**ENV, "COSIGN_PASSWORD": (COSIGN_DIR / "cosign.password").read_text().strip()},
                   capture_output=True, text=True, check=True)
    t_sign = time.perf_counter()
    data = (work / "memory.json").read_bytes()
    return {"tag": tag, "ref": f"{REPO}:{tag}@{digest}", "digest": digest, "items": len(items), "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(), "sources": {s: sum(1 for i in items if i.get("source") == s) for s in ("verified", "critique")},
            "seconds": {"push": round(t_push - t0, 2), "sign": round(t_sign - t_push, 2)}}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--collection", required=True)
    ap.add_argument("--tag", required=True)
    a = ap.parse_args()
    pf = subprocess.Popen(["kubectl", "-n", "data", "port-forward", "svc/qdrant", "16333:6333"], env=ENV,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        time.sleep(2.5)
        items = scroll(16333, a.collection)
    finally:
        pf.terminate()
    res = publish(items, a.tag, {"collection": a.collection})
    out = ROOT / "results" / "ch16" / f"snapshot_{a.tag}.json"
    out.write_text(json.dumps(res, ensure_ascii=False, indent=2))
    print(json.dumps(res, ensure_ascii=False))


if __name__ == "__main__":
    main()
