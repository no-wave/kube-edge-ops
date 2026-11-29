"""4장 vLLM GPU 서빙 확인 — 응답 시간과 동시 요청 처리량을 잰다.

Mac 에서 실행한다. 터널(lab/infra/edge/tunnel.sh)이 열려 있어야 하고,
이 스크립트가 kubectl port-forward 로 vllm-judge 서비스를 127.0.0.1:18000 에 붙인다.
결과는 lab/results/ch04/vllm_smoke.json 에 쓴다.
"""
import json
import os
import subprocess
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results" / "ch04" / "vllm_smoke.json"
KUBECONFIG = os.path.expanduser("~/.kube/cl-al-ops.yaml")
PORT = 18000
URL = f"http://127.0.0.1:{PORT}/v1/chat/completions"
CONCURRENCY = [1, 8, 32]
MAX_TOKENS = 256
PROMPT = "센서 값이 평균에서 3 표준편차 벗어났다. 드리프트인지 이상치인지 판단하는 기준을 두 문장으로 설명하라."


def chat(_: int) -> dict:
    body = {
        "model": "judge",
        "messages": [{"role": "user", "content": PROMPT}],
        "max_tokens": MAX_TOKENS,
        "temperature": 0.7,
        "chat_template_kwargs": {"enable_thinking": False},
    }
    req = urllib.request.Request(URL, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=300) as r:
        data = json.load(r)
    return {"latency_s": time.perf_counter() - t0, "completion_tokens": data["usage"]["completion_tokens"]}


def run(concurrency: int) -> dict:
    n = max(concurrency * 2, 4)
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=concurrency) as ex:
        res = list(ex.map(chat, range(n)))
    wall = time.perf_counter() - t0
    toks = sum(r["completion_tokens"] for r in res)
    lat = sorted(r["latency_s"] for r in res)
    return {
        "concurrency": concurrency,
        "requests": n,
        "wall_s": round(wall, 2),
        "completion_tokens": toks,
        "output_tokens_per_s": round(toks / wall, 1),
        "latency_p50_s": round(lat[len(lat) // 2], 2),
        "latency_max_s": round(lat[-1], 2),
    }


def main() -> None:
    env = {**os.environ, "KUBECONFIG": KUBECONFIG}
    pf = subprocess.Popen(
        ["kubectl", "-n", "train-eval", "port-forward", "svc/vllm-judge", f"{PORT}:8000"],
        env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        time.sleep(3)
        chat(0)  # 첫 요청(워밍업)은 결과에서 뺀다
        runs = [run(c) for c in CONCURRENCY]
    finally:
        pf.terminate()

    pod = json.loads(subprocess.run(
        ["kubectl", "-n", "train-eval", "get", "pod", "-l", "app=vllm-judge", "-o", "json"],
        env=env, capture_output=True, text=True, check=True).stdout)["items"][0]
    conds = {c["type"]: c["lastTransitionTime"] for c in pod["status"]["conditions"]}
    created = datetime.fromisoformat(pod["metadata"]["creationTimestamp"].replace("Z", "+00:00"))
    ready = datetime.fromisoformat(conds["Ready"].replace("Z", "+00:00"))

    result = {
        "measured_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "vllm_image": pod["spec"]["containers"][0]["image"],
        "model": "Qwen/Qwen3-8B",
        "gpus": 1,
        "gpu_model": "NVIDIA H200 NVL",
        "max_tokens": MAX_TOKENS,
        "pod_seconds_to_ready": round((ready - created).total_seconds(), 1),
        "runs": runs,
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
