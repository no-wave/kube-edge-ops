"""연속 학습 재학습(13장) — 단계마다 새 라벨(손상 한 종류)이 들어올 때 학생을 갱신하고 망각을 잰다.

방법
  finetune  직전 모델에서 새 단계 라벨만으로 미세조정(EPOCHS_FT)
  replay    같은 단계 수·같은 새 데이터에 리플레이 버퍼(seed 1,000장 + 지난 단계 라벨) 표본을 배치마다 같은 수로 섞는다
  joint     처음부터 seed + 지금까지의 모든 라벨로 다시 학습(120 epoch). 계산이 가장 많이 드는 상한선
평가 영역(도메인): clean, noise, blur, brightness(test 2,700장, 강도 1~5 평균, 손상 난수 고정)
  단계 순서가 clean(v0) → s1 → s2 → s3 이면 정확도 행렬 R[i][j] = 단계 i 뒤 영역 j 정확도
  BWT = mean_{j<T} (R[T][j] − R[j][j])   (음수면 잊었다)
모드
  sweep  방법 × 시드 전부, 결과 S3 eurosat/cl/<tag>/sweep.json
  step   운영 경로 한 단계: --init(직전 모델 pt 키 또는 v0) --new(새 npz) --buffer(지난 npz…) → pt·onnx·metrics
         S3 eurosat/models/cl-<tag>/{model.pt,model.onnx,metrics.json}
Kubeflow Trainer TrainJob(torch-distributed, 노드 1, GPU 1)에서 돈다
"""
import argparse
import io
import json
import os
import sys
import time

import numpy as np
import torch
import torch.nn.functional as F

sys.path.insert(0, os.path.dirname(__file__))
from corrupt import KINDS, corrupt  # noqa: E402
from train_student import S3, BUCKET, Student, augment, load  # noqa: E402

DOMAINS = ("clean",) + KINDS
EPOCHS_V0, EPOCHS_FT = 120, 30
DEV = "cuda"


def load_labeled(key: str) -> dict:
    z = np.load(io.BytesIO(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
    return {k: z[k] for k in z.files}


def eval_sets() -> dict:
    xt, yt = load("eurosat/v1/test.npz")
    rng = np.random.default_rng(123)
    sets = {"clean": [(xt, yt)]}
    for k in KINDS:
        sets[k] = [(corrupt(xt, k, s, rng), yt) for s in range(1, 6)]
    return sets


@torch.no_grad()
def evaluate(model, sets) -> dict:
    model.eval()
    out = {}
    for d, items in sets.items():
        accs = []
        for x, y in items:
            correct = 0
            for i in range(0, len(x), 1024):
                correct += (model(torch.from_numpy(x[i:i + 1024]).float().to(DEV))[0].argmax(1).cpu().numpy() == y[i:i + 1024]).sum()
            accs.append(correct / len(x))
        out[d] = round(float(np.mean(accs)), 4)
    return out


def fit(model, x: np.ndarray, y: np.ndarray, epochs: int, lr: float, buf_x=None, buf_y=None, bs: int = 64) -> float:
    """x,y 를 epochs 만큼 돈다. buf_x 가 있으면 배치마다 같은 수의 리플레이 표본을 붙인다."""
    X, Y = torch.from_numpy(x).float().to(DEV), torch.from_numpy(y).to(DEV)
    if buf_x is not None:
        BX, BY = torch.from_numpy(buf_x).float().to(DEV), torch.from_numpy(buf_y).to(DEV)
    opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=5e-4)
    steps = epochs * ((len(X) + bs - 1) // bs)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, max_lr=lr, total_steps=steps)
    torch.cuda.synchronize(); t0 = time.perf_counter()
    for _ in range(epochs):
        model.train()
        perm = torch.randperm(len(X), device=DEV)
        for i in range(0, len(X), bs):
            idx = perm[i:i + bs]
            xb, yb = X[idx], Y[idx]
            if buf_x is not None:
                j = torch.randint(0, len(BX), (len(idx),), device=DEV)
                xb, yb = torch.cat([xb, BX[j]]), torch.cat([yb, BY[j]])
            logits, _ = model(augment(xb))
            loss = F.cross_entropy(logits, yb, label_smoothing=0.05)
            opt.zero_grad(); loss.backward(); opt.step(); sched.step()
    torch.cuda.synchronize()
    return time.perf_counter() - t0


def v0(seed: int):
    torch.manual_seed(seed); np.random.seed(seed)
    xs, ys = load("eurosat/v1/seed.npz")
    m = Student().to(DEV)
    t = fit(m, xs, ys, EPOCHS_V0, 3e-3, bs=128)
    return m, xs, ys, t


def bwt(R: list[dict], order: list[str]) -> float:
    T = len(R) - 1
    return round(float(np.mean([R[T][order[j]] - R[j][order[j]] for j in range(T)])), 4)


def sweep(a) -> dict:
    sets = eval_sets()
    stages = [load_labeled(k) for k in a.stages]
    order = ["clean"] + [str(s["kind"][0]) for s in stages]
    res = {"stages": a.stages, "order": order, "stage_rows": [int(len(s["y"])) for s in stages],
           "stage_label_accuracy": [round(float((s["y"] == s["gt"]).mean()), 4) for s in stages], "methods": {}}
    for method in a.methods:
        for seed in a.seeds:
            model, xs, ys, t_v0 = v0(seed)
            R, secs = [evaluate(model, sets)], [round(t_v0, 2)]
            seen_x, seen_y = [xs], [ys]
            for st in stages:
                torch.manual_seed(seed + 100 * len(R))
                if method == "finetune":
                    secs.append(round(fit(model, st["x"], st["y"], EPOCHS_FT, 1e-3), 2))
                elif method == "replay":
                    secs.append(round(fit(model, st["x"], st["y"], EPOCHS_FT, 1e-3, np.concatenate(seen_x),
                                          np.concatenate(seen_y)), 2))
                elif method == "joint":
                    model = Student().to(DEV)
                    secs.append(round(fit(model, np.concatenate(seen_x + [st["x"]]), np.concatenate(seen_y + [st["y"]]),
                                          EPOCHS_V0, 3e-3, bs=128), 2))
                seen_x.append(st["x"]); seen_y.append(st["y"])
                R.append(evaluate(model, sets))
            res["methods"].setdefault(method, []).append({"seed": seed, "R": R, "train_s": secs, "bwt": bwt(R, order),
                                                          "final": R[-1], "final_mean": round(float(np.mean(list(R[-1].values()))), 4)})
            print(method, seed, R[-1], flush=True)
    for method, rs in res["methods"].items():
        res.setdefault("summary", {})[method] = {
            "bwt": {"mean": round(float(np.mean([r["bwt"] for r in rs])), 4), "std": round(float(np.std([r["bwt"] for r in rs])), 4)},
            "final": {d: round(float(np.mean([r["final"][d] for r in rs])), 4) for d in DOMAINS},
            "final_mean": round(float(np.mean([r["final_mean"] for r in rs])), 4),
            "train_s_total": round(float(np.mean([sum(r["train_s"][1:]) for r in rs])), 2)}
    S3.put_object(Bucket=BUCKET, Key=f"eurosat/cl/{a.tag}/sweep.json", Body=json.dumps(res, ensure_ascii=False, indent=2).encode())
    return res


def step(a) -> dict:
    sets = eval_sets()
    t0 = time.perf_counter()
    if a.init == "v0":
        model, xs, ys, _ = v0(0)
    else:
        model = Student().to(DEV)
        model.load_state_dict(torch.load(io.BytesIO(S3.get_object(Bucket=BUCKET, Key=a.init)["Body"].read()), map_location=DEV))
        xs, ys = load("eurosat/v1/seed.npz")
    before = evaluate(model, sets)
    new = load_labeled(a.new)
    bx, by = [xs], [ys]
    for k in a.buffer:
        b = load_labeled(k)
        bx.append(b["x"]); by.append(b["y"])
    torch.manual_seed(0)
    if a.method == "finetune":   # 게이트가 막는지 보려고 리플레이 없이도 낼 수 있다
        train_s = fit(model, new["x"], new["y"], EPOCHS_FT, 1e-3)
    else:
        train_s = fit(model, new["x"], new["y"], EPOCHS_FT, 1e-3, np.concatenate(bx), np.concatenate(by))
    after = evaluate(model, sets)
    prefix = f"eurosat/models/cl-{a.tag}"
    buf = io.BytesIO(); torch.save(model.state_dict(), buf)
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/model.pt", Body=buf.getvalue())
    m = model.cpu().eval()
    ob = io.BytesIO()
    torch.onnx.export(m, (torch.zeros(1, 64, 64, 3),), ob, input_names=["image"], output_names=["logits", "embedding"],
                      dynamic_axes={"image": {0: "N"}, "logits": {0: "N"}, "embedding": {0: "N"}}, opset_version=18, dynamo=False)
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/model.onnx", Body=ob.getvalue())
    metrics = {"tag": a.tag, "method": a.method, "init": a.init, "new": a.new, "buffer": a.buffer, "new_rows": int(len(new["y"])),
               "new_kind": str(new["kind"][0]), "buffer_rows": int(sum(len(y) for y in by)),
               "new_label_accuracy": round(float((new["y"] == new["gt"]).mean()), 4),
               "before": before, "after": after, "delta": {d: round(after[d] - before[d], 4) for d in DOMAINS},
               "train_s": round(train_s, 2), "total_s": round(time.perf_counter() - t0, 2), "onnx_bytes": ob.tell(),
               "model_pt": f"{prefix}/model.pt", "model_onnx": f"{prefix}/model.onnx"}
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/metrics.json", Body=json.dumps(metrics, ensure_ascii=False, indent=2).encode())
    return metrics


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["sweep", "step"])
    ap.add_argument("--tag", required=True)
    ap.add_argument("--stages", nargs="*", default=[])
    ap.add_argument("--methods", nargs="*", default=["finetune", "replay", "joint"])
    ap.add_argument("--seeds", nargs="*", type=int, default=[0, 1, 2])
    ap.add_argument("--init", default="v0")
    ap.add_argument("--new", default="")
    ap.add_argument("--buffer", nargs="*", default=[])
    ap.add_argument("--method", default="replay", choices=["replay", "finetune"])
    a = ap.parse_args()
    res = sweep(a) if a.mode == "sweep" else step(a)
    print("RESULT " + json.dumps(res if a.mode == "step" else {"tag": a.tag, "summary": res["summary"], "order": res["order"]},
                                 ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
