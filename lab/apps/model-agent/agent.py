"""엣지 모델 에이전트 — GitOps 가 정한 모델 참조를 엣지 미러에서 받아 서명을 확인하고 올린다.

환경 변수
  MODEL_REF   레포:태그@다이제스트(예: models/sensor-ae:3@sha256:…). fleet 저장소의 overlay 가 정한다
              다이제스트가 있으면 태그를 조회하지 않는다. 망이 끊긴 엣지에서 미러가 상류에 태그를 묻느라 기다리지 않는다
              태그만 주면(models/sensor-ae:3) 미러에 다이제스트를 묻는다
  REGISTRY    엣지 미러 주소(기본 127.0.0.1:5000). 처음 요청이면 미러가 중앙 Zot 에서 받아 온다
  PUBKEY      cosign 공개 키 경로
  MODEL_DIR   받은 모델을 두는 곳(hostPath). 다이제스트별 디렉터리라 같은 버전은 다시 받지 않는다
순서: 다이제스트 확인 → cosign 서명 검증(같은 키로 검증해 둔 캐시면 로컬 해시 재확인) → oras pull → onnxruntime 시험 추론 → /tmp/ready 생성(readiness)
서명 검증이나 시험 추론에 실패하면 Ready 가 되지 않는다. Deployment 가 maxUnavailable 0 이라 옛 버전이 계속 돈다.
로그: ACTIVE {...} 한 줄(측정 코드가 읽는다), 실패 시 REJECT {...}
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import onnxruntime as ort

REF = os.environ["MODEL_REF"]
REGISTRY = os.environ.get("REGISTRY", "127.0.0.1:5000")
PUBKEY = os.environ.get("PUBKEY", "/etc/cl-al-ops/cosign.pub")
MODEL_DIR = Path(os.environ.get("MODEL_DIR", "/var/lib/cl-al-ops/models"))
ARTIFACT_TYPE = "application/vnd.cl-al-ops.model.v1"
# 11장: Triton 모델 저장소를 함께 꾸민다(비우면 하지 않는다)
#   TRITON_REPO/<TRITON_MODEL>/config.pbtxt ← TRITON_CONFIG 파일
#   TRITON_REPO/<TRITON_MODEL>/1 → 받은 다이제스트 디렉터리(model.onnx 가 있다). 심볼릭 링크를 원자적으로 바꾼다
TRITON_REPO = os.environ.get("TRITON_REPO", "")
TRITON_MODEL = os.environ.get("TRITON_MODEL", "student")
TRITON_CONFIG = os.environ.get("TRITON_CONFIG", "/etc/cl-al-ops/triton/config.pbtxt")


def run(*args: str) -> str:
    return subprocess.run(list(args), capture_output=True, text=True, check=True).stdout


def report(kind: str, **kw) -> None:
    print(kind + " " + json.dumps({"ref": REF, "node": os.environ.get("NODE_NAME"), "t_ns": time.time_ns(), **kw}), flush=True)


def local_verified(dest: Path, digest: str, pub_sha: str | None) -> bool:
    """저장한 매니페스트 원본과 레이어 파일이 digest 와 맞는가. pub_sha 를 주면 같은 키로 검증한 기록도 본다."""
    try:
        if pub_sha is not None:
            v = json.loads((dest / "verified.json").read_text())
            if v.get("digest") != digest or v.get("pubkey_sha256") != pub_sha:
                return False
        raw = (dest / "manifest.json").read_bytes()
        if "sha256:" + hashlib.sha256(raw).hexdigest() != digest:
            return False
        for layer in json.loads(raw)["layers"]:
            f = dest / layer["annotations"]["org.opencontainers.image.title"]
            if "sha256:" + hashlib.sha256(f.read_bytes()).hexdigest() != layer["digest"]:
                return False
        return True
    except (OSError, ValueError, KeyError):
        return False


def link_triton(dest: Path) -> None:
    mdir = Path(TRITON_REPO) / TRITON_MODEL
    mdir.mkdir(parents=True, exist_ok=True)
    cfg = Path(TRITON_CONFIG).read_bytes()
    if not (mdir / "config.pbtxt").exists() or (mdir / "config.pbtxt").read_bytes() != cfg:
        (mdir / ".config.tmp").write_bytes(cfg)
        (mdir / ".config.tmp").replace(mdir / "config.pbtxt")
    tmp = mdir / ".1.tmp"
    if tmp.is_symlink() or tmp.exists():
        tmp.unlink()
    tmp.symlink_to(dest.resolve())
    tmp.replace(mdir / "1")


def main() -> None:
    t0 = time.perf_counter()
    name, _, pinned = REF.partition("@")
    repo = name.rsplit(":", 1)[0] if ":" in name.rsplit("/", 1)[-1] else name
    if pinned:
        digest = pinned
    else:
        try:
            digest = run("oras", "resolve", "--plain-http", f"{REGISTRY}/{name}").strip()
        except subprocess.CalledProcessError as e:
            report("REJECT", stage="resolve", error=e.stderr.strip()[-300:]); sys.exit(1)
    t_resolve = time.perf_counter()

    dest = MODEL_DIR / digest.replace(":", "_")
    pub_sha = hashlib.sha256(Path(PUBKEY).read_bytes()).hexdigest()

    # 서명 검증: 투명성 로그 없이 공개 키로만 확인한다(실습 환경, CLAUDE.md 6장 참고)
    # 같은 공개 키로 이미 검증해 받아 둔 다이제스트면 로컬 해시만 다시 맞춘다(local_verified).
    # 서명은 매니페스트 다이제스트에 걸리고 매니페스트는 레이어 다이제스트를 담으므로, 저장한 매니페스트 원본과
    # 레이어 파일의 sha256 이 맞으면 서명이 덮는 내용과 같다. 망이 끊긴 엣지에서 미러가 상류를 묻느라 기다리지 않는다
    verify_mode = "local" if local_verified(dest, digest, pub_sha) else "cosign"
    if verify_mode == "cosign":
        try:
            run("cosign", "verify", "--key", PUBKEY, "--insecure-ignore-tlog=true", "--allow-http-registry",
                f"{REGISTRY}/{repo}@{digest}")
        except subprocess.CalledProcessError as e:
            report("REJECT", stage="verify", digest=digest, error=e.stderr.strip()[-300:]); sys.exit(1)
    t_verify = time.perf_counter()

    cache_hit = (dest / "model.onnx").exists()
    if not cache_hit:
        tmp = dest.with_suffix(".tmp")
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.mkdir(parents=True)
        raw = run("oras", "manifest", "fetch", "--plain-http", f"{REGISTRY}/{repo}@{digest}")
        manifest = json.loads(raw)
        if manifest.get("artifactType") != ARTIFACT_TYPE:
            report("REJECT", stage="type", digest=digest, artifact_type=manifest.get("artifactType")); sys.exit(1)
        run("oras", "pull", "--plain-http", "-o", str(tmp), f"{REGISTRY}/{repo}@{digest}")
        (tmp / "manifest.json").write_text(raw)  # 원본 바이트 그대로 둔다(다이제스트 재확인용)
        tmp.rename(dest)
    if verify_mode == "cosign" and local_verified(dest, digest, None):
        (dest / "verified.json").write_text(json.dumps({"digest": digest, "pubkey_sha256": pub_sha, "t_ns": time.time_ns()}))
    t_pull = time.perf_counter()

    manifest = json.loads((dest / "manifest.json").read_text())
    sess = ort.InferenceSession(str(dest / "model.onnx"), providers=["CPUExecutionProvider"])
    inp = sess.get_inputs()[0]
    # 시험 입력: 동적 축(배치)은 4, 나머지는 모델이 정한 크기(센서 [N,8], 비전 [N,64,64,3])
    x = np.zeros([d if isinstance(d, int) else 4 for d in inp.shape], dtype=np.float32)
    score = sess.run(None, {inp.name: x})[0]
    t_ready = time.perf_counter()
    if TRITON_REPO:
        link_triton(dest)

    current = MODEL_DIR / "current"
    tmp_link = MODEL_DIR / ".current.tmp"
    if tmp_link.is_symlink() or tmp_link.exists():
        tmp_link.unlink()
    tmp_link.symlink_to(dest.name)
    tmp_link.replace(current)
    Path("/tmp/ready").write_text(digest)
    ann = manifest.get("annotations", {})
    report("ACTIVE", digest=digest, version=ann.get("org.opencontainers.image.version"),
           mlflow_run=ann.get("cl-al-ops.mlflow.run_id"), cache_hit=cache_hit, pinned=bool(pinned), verify_mode=verify_mode,
           bytes=sum(l["size"] for l in manifest.get("layers", [])),
           resolve_ms=round((t_resolve - t0) * 1000), verify_ms=round((t_verify - t_resolve) * 1000),
           pull_ms=round((t_pull - t_verify) * 1000), load_ms=round((t_ready - t_pull) * 1000),
           selftest_score_shape=list(score.shape))
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
