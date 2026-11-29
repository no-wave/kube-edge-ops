"""엣지 SLM 아티팩트 서명(16장) — 서버에서 Zot 에 올린 GGUF(models/qwen3.5-4b:q4_k_m)의 다이제스트를 Mac 에서 cosign 으로 서명한다.

GGUF(2.78GB)를 Mac 으로 가져오지 않는다. 서명은 매니페스트 다이제스트에만 붙는다(서명 키는 Mac 에만 있다)
  lab/.venv/bin/python lab/code/ch16/sign_slm.py
결과: lab/results/ch16/sign_slm.json
"""
import base64
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "code" / "ch06"))
from publish_model import BIN, COSIGN_DIR, ENV, SIGNING_CONFIG, ZOT, sh  # noqa: E402

REF = "models/qwen3.5-4b:q4_k_m"

zpw = base64.b64decode(sh("kubectl", "-n", "registry", "get", "secret", "zot-auth", "-o", "jsonpath={.data.password}")).decode()
digest = sh(str(BIN / "oras"), "resolve", "--plain-http", f"{ZOT}/{REF}").strip()
man = json.loads(sh(str(BIN / "oras"), "manifest", "fetch", "--plain-http", f"{ZOT}/{REF}@{digest}"))
t0 = time.perf_counter()
subprocess.run([str(BIN / "cosign"), "sign", "-y", "--key", str(COSIGN_DIR / "cosign.key"), "--signing-config", str(SIGNING_CONFIG),
                "--allow-http-registry", "--registry-username", "book", "--registry-password", zpw, f"{ZOT}/{REF.split(':')[0]}@{digest}"],
               env={**ENV, "COSIGN_PASSWORD": (COSIGN_DIR / "cosign.password").read_text().strip()}, capture_output=True, text=True, check=True)
res = {"ref": f"{REF}@{digest}", "digest": digest, "layers": [{"mediaType": l["mediaType"], "size": l["size"]} for l in man["layers"]],
       "sign_s": round(time.perf_counter() - t0, 2)}
out = ROOT / "results" / "ch16" / "sign_slm.json"
out.parent.mkdir(parents=True, exist_ok=True)
out.write_text(json.dumps(res, indent=2))
print(json.dumps(res))
