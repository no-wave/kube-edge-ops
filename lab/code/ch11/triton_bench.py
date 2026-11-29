"""엣지 Triton CPU 추론 실측(11장) — 학생 모델을 배치 크기별로 돌려 지연·처리량·정확도를 잰다.

  python triton_bench.py --url 127.0.0.1:18000 --npz test.npz --out ../../results/ch11/triton_cpu.json [--label 이름]
정확도는 GPU 평가(metrics.json 의 clean)와 같아야 한다. 같은 ONNX 를 CPU 로 돌린 것이라서다
"""
import argparse
import json
import platform
import time

import numpy as np
import tritonclient.http as th


def infer(cli: th.InferenceServerClient, x: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    inp = th.InferInput("image", list(x.shape), "FP32")
    inp.set_data_from_numpy(x.astype(np.float32), binary_data=True)
    out = [th.InferRequestedOutput("logits", binary_data=True), th.InferRequestedOutput("embedding", binary_data=True)]
    r = cli.infer("student", [inp], outputs=out)
    return r.as_numpy("logits"), r.as_numpy("embedding")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="127.0.0.1:18000")
    ap.add_argument("--npz", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--label", default="")
    ap.add_argument("--batches", default="1,8,32,64")
    ap.add_argument("--n", type=int, default=1024)    # 배치 크기마다 이만큼 장을 돌린다
    a = ap.parse_args()
    z = np.load(a.npz)
    x, y = z["x"], z["y"]
    cli = th.InferenceServerClient(a.url)
    meta = cli.get_model_metadata("student")
    # 정확도: 전체 test 를 배치 64 로
    pred = np.concatenate([infer(cli, x[i:i + 64])[0].argmax(1) for i in range(0, len(x), 64)])
    acc = round(float((pred == y).mean()), 4)
    res = {"label": a.label, "model": meta, "test_rows": int(len(x)), "accuracy_clean": acc, "batches": {}}
    for bs in [int(b) for b in a.batches.split(",")]:
        for i in range(3):    # 데우기
            infer(cli, x[:bs])
        lat = []
        t0 = time.perf_counter()
        for i in range(0, a.n, bs):
            t = time.perf_counter()
            infer(cli, x[i:i + bs])
            lat.append(time.perf_counter() - t)
        wall = time.perf_counter() - t0
        lat_ms = np.array(lat) * 1e3
        res["batches"][str(bs)] = {"requests": len(lat), "images": a.n, "p50_ms": round(float(np.median(lat_ms)), 2),
                                   "p99_ms": round(float(np.percentile(lat_ms, 99)), 2),
                                   "ms_per_image": round(float(np.median(lat_ms)) / bs, 3),
                                   "images_per_s": round(a.n / wall, 1)}
        print(bs, res["batches"][str(bs)], flush=True)
    stats = cli.get_inference_statistics("student")
    res["server_stats"] = stats["model_stats"][0]["inference_stats"]
    res["client_host"] = platform.machine()
    res["t_ns"] = time.time_ns()
    print("accuracy", acc)
    with open(a.out, "w") as f:
        json.dump(res, f, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    main()
