"""학생 증류(14장) — 중앙 Teacher(Triton GPU)의 soft label 로 엣지 학생(같은 61,338 파라미터 CNN)을 다시 가르친다.

데이터
  라벨 있음: seed 1,000장 + 13장 단계 라벨(s1·s2·s3, 1,020장). 정답(Teacher·검수 라벨) CE
  라벨 없음: 중앙 보관 풀 13,700장(12장 Teacher 학습 풀과 같다. 라벨은 쓰지 않는다)을 VIEWS 번 손상(종류·강도 무작위)한 영상
            soft label 은 hitl/teacher(Triton)에게 묻는다(온도 T 로 다시 부드럽게 한다: softmax(logit/T))
  --unlabeled stream 이면 라벨 없는 영상을 엣지 스트림 카메라 순열 앞 4,800장씩 9,600장(Teacher 가 학습에 쓰지 않은 영상)으로 바꾼다
변형(시드마다)
  hard_p2   13장 p2(게이트 통과 후보)를 그대로 평가만 한다(기준)
  kd        처음부터 증류: loss = α·T²·KL(student/T ‖ teacher/T) + (1−α)·CE(라벨 있는 배치)
  kd_p2     p2 가중치에서 시작해 같은 증류
  ce_p2     대조: p2 에서 시작해 같은 영상에 soft label 대신 정답 라벨로 CE(라벨 13,700개를 다 쓴 상한)
평가: clean·noise·blur·brightness(강도 1~5 평균)와 mCA, Teacher 와의 일치율(test 원본·손상)
결과: S3 eurosat/distill/<tag>/result.json, 최고 변형의 첫 시드 ONNX 를 eurosat/models/student-<tag>/model.onnx(+metrics.json)
  python distill.py --tag d1 --p2 eurosat/models/cl-…-p2/model.pt --stages eurosat/labeled/…s1.npz …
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
from train_cl import DEV, eval_sets, evaluate, load_labeled  # noqa: E402
from train_student import BUCKET, S3, Student, augment, load  # noqa: E402

TEACHER = os.environ.get("TEACHER_URL", "http://teacher.hitl.svc:8000")
CAM_SEED = {"site-a": 11, "site-b": 12}
VIEWS, T, ALPHA, EPOCHS = 4, 4.0, 0.7, 30


def teacher_logits(x: np.ndarray) -> np.ndarray:
    """Triton HTTP v2(바이너리 텐서)로 Teacher logits 를 받는다."""
    import urllib.request
    out = []
    for i in range(0, len(x), 256):
        b = np.ascontiguousarray(x[i:i + 256], dtype=np.float32)
        head = json.dumps({"inputs": [{"name": "image", "shape": list(b.shape), "datatype": "FP32",
                                       "parameters": {"binary_data_size": b.nbytes}}],
                           "outputs": [{"name": "logits", "parameters": {"binary_data": True}}]}).encode()
        req = urllib.request.Request(f"{TEACHER}/v2/models/teacher/infer", data=head + b.tobytes(), method="POST",
                                     headers={"Inference-Header-Content-Length": str(len(head)),
                                              "Content-Type": "application/octet-stream"})
        with urllib.request.urlopen(req, timeout=60) as r:
            hl = int(r.headers["Inference-Header-Content-Length"])
            raw = r.read()
        out.append(np.frombuffer(raw[hl:], np.float32).reshape(len(b), 10))
    return np.concatenate(out)


def pool_views(seed: int, source: str = "pool") -> tuple[np.ndarray, np.ndarray]:
    xs, ys = [], []
    for site, s in CAM_SEED.items():
        x, y = load(f"eurosat/v1/stream-{site}.npz")
        o = np.random.default_rng(s).permutation(len(x))
        o = o[4800:] if source == "pool" else o[:4800]
        xs.append(x[o]); ys.append(y[o])
    x, y = np.concatenate(xs), np.concatenate(ys)
    rng = np.random.default_rng(seed)
    views = [x]
    for v in range(VIEWS - 1):
        kinds = rng.choice(len(KINDS), len(x))
        sev = rng.integers(1, 6, len(x))
        y_ = x.copy()
        for ki, k in enumerate(KINDS):
            for s in range(1, 6):
                m = (kinds == ki) & (sev == s)
                if m.any():
                    y_[m] = corrupt(x[m], k, s, rng)
        views.append(y_)
    return np.concatenate(views), np.tile(y, VIEWS)


@torch.no_grad()
def agreement(model, sets, tlog: dict) -> float:
    model.eval()
    agree, n = 0, 0
    for d, items in sets.items():
        for i, (x, _) in enumerate(items):
            p = np.concatenate([model(torch.from_numpy(x[j:j + 1024]).float().to(DEV))[0].argmax(1).cpu().numpy()
                                for j in range(0, len(x), 1024)])
            agree += (p == tlog[(d, i)].argmax(1)).sum(); n += len(x)
    return round(float(agree / n), 4)


def kd_fit(model, ux, ut, lx, ly, seed: int, hard=None) -> float:
    """hard 가 있으면(ce 대조) soft label 대신 그 정답으로 CE 를 건다."""
    torch.manual_seed(seed)
    UX, UT = torch.from_numpy(ux).float().to(DEV), torch.from_numpy(ut).float().to(DEV)
    LX, LY = torch.from_numpy(lx).float().to(DEV), torch.from_numpy(ly).to(DEV)
    HY = None if hard is None else torch.from_numpy(hard).to(DEV)
    bs = 256
    opt = torch.optim.AdamW(model.parameters(), lr=3e-3, weight_decay=5e-4)
    steps = EPOCHS * ((len(UX) + bs - 1) // bs)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, max_lr=3e-3, total_steps=steps)
    torch.cuda.synchronize(); t0 = time.perf_counter()
    for _ in range(EPOCHS):
        model.train()
        perm = torch.randperm(len(UX), device=DEV)
        for i in range(0, len(UX), bs):
            idx = perm[i:i + bs]
            s_log, _ = model(UX[idx])
            if hard is None:
                kd = F.kl_div(F.log_softmax(s_log / T, 1), F.softmax(UT[idx] / T, 1), reduction="batchmean") * T * T
            else:
                kd = F.cross_entropy(s_log, HY[idx], label_smoothing=0.05)
            j = torch.randint(0, len(LX), (64,), device=DEV)
            l_log, _ = model(augment(LX[j]))
            loss = ALPHA * kd + (1 - ALPHA) * F.cross_entropy(l_log, LY[j], label_smoothing=0.05)
            opt.zero_grad(); loss.backward(); opt.step(); sched.step()
    torch.cuda.synchronize()
    return time.perf_counter() - t0


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--p2", required=True)
    ap.add_argument("--stages", nargs="+", required=True)
    ap.add_argument("--seeds", nargs="*", type=int, default=[0, 1, 2])
    ap.add_argument("--unlabeled", default="pool", choices=["pool", "stream"])
    ap.add_argument("--variants", nargs="*", default=["hard_p2", "kd", "kd_p2"])
    a = ap.parse_args()
    t0 = time.perf_counter()
    sets = eval_sets()
    tlog = {(d, i): teacher_logits(x) for d, items in sets.items() for i, (x, _) in enumerate(items)}
    ux, uy = pool_views(0, a.unlabeled)
    t1 = time.perf_counter()
    ut = teacher_logits(ux)
    t_soft = time.perf_counter() - t1
    xs, ys = load("eurosat/v1/seed.npz")
    lx, ly = [xs], [ys]
    for k in a.stages:
        z = load_labeled(k); lx.append(z["x"]); ly.append(z["y"])
    lx, ly = np.concatenate(lx), np.concatenate(ly)
    p2_state = torch.load(io.BytesIO(S3.get_object(Bucket=BUCKET, Key=a.p2)["Body"].read()), map_location=DEV)
    res = {"tag": a.tag, "unlabeled": a.unlabeled, "teacher_soft_accuracy": round(float((ut.argmax(1) == uy).mean()), 4),
           "unlabeled_rows": int(len(ux)), "labeled_rows": int(len(lx)), "views": VIEWS, "T": T, "alpha": ALPHA,
           "epochs": EPOCHS, "soft_label_s": round(t_soft, 2), "soft_label_img_per_s": round(len(ux) / t_soft, 1),
           "variants": {}}
    best = None
    for v in a.variants:
        for seed in (a.seeds if v != "hard_p2" else a.seeds[:1]):
            model = Student().to(DEV)
            if v.endswith("p2"):
                model.load_state_dict(p2_state)
            train_s = 0.0 if v == "hard_p2" else kd_fit(model, ux, ut, lx, ly, seed, uy if v.startswith("ce") else None)
            acc = evaluate(model, sets)
            r = {"seed": seed, **acc, "mCA": round(float(np.mean([acc[k] for k in KINDS])), 4),
                 "teacher_agreement": agreement(model, sets, tlog), "train_s": round(train_s, 2)}
            res["variants"].setdefault(v, []).append(r)
            print(v, r, flush=True)
            if seed == a.seeds[0] and (best is None or r["mCA"] > best[1]["mCA"]):
                best = (v, r, {k: t.detach().cpu().clone() for k, t in model.state_dict().items()})
    res["summary"] = {v: {k: {"mean": round(float(np.mean([r[k] for r in rs])), 4), "std": round(float(np.std([r[k] for r in rs])), 4)}
                          for k in ("clean", "noise", "blur", "brightness", "mCA", "teacher_agreement")}
                      for v, rs in res["variants"].items()}
    v, r, state = best
    m = Student(); m.load_state_dict(state); m.eval()
    ob = io.BytesIO()
    torch.onnx.export(m, (torch.zeros(1, 64, 64, 3),), ob, input_names=["image"], output_names=["logits", "embedding"],
                      dynamic_axes={"image": {0: "N"}, "logits": {0: "N"}, "embedding": {0: "N"}}, opset_version=18, dynamo=False)
    prefix = f"eurosat/models/student-{a.tag}"
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/model.onnx", Body=ob.getvalue())
    acc = {"clean": r["clean"], **{k: [r[k]] for k in KINDS}}
    metrics = {"tag": a.tag, "variant": v, "seed": r["seed"], "train_rows": int(len(lx) + len(ux)), "extra": a.stages,
               "picks": "", "n_picks": 0, "epochs": EPOCHS, "params": sum(p.numel() for p in m.parameters()),
               "onnx_bytes": ob.tell(), "device": torch.cuda.get_device_name(0), "accuracy": acc,
               "seconds": {"train": r["train_s"]}, "torch": torch.__version__, "distill": {"T": T, "alpha": ALPHA, "views": VIEWS},
               "note": "accuracy 의 손상 값은 강도 1~5 평균 하나다(11장 metrics 는 강도별 5개)"}
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/metrics.json", Body=json.dumps(metrics, ensure_ascii=False, indent=2).encode())
    res["best"] = {"variant": v, "seed": r["seed"], "onnx": f"{prefix}/model.onnx", "mCA": r["mCA"]}
    res["total_s"] = round(time.perf_counter() - t0, 1)
    S3.put_object(Bucket=BUCKET, Key=f"eurosat/distill/{a.tag}/result.json", Body=json.dumps(res, ensure_ascii=False, indent=2).encode())
    print("RESULT " + json.dumps({"summary": res["summary"], "best": res["best"]}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
