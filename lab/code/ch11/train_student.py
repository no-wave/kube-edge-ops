"""엣지 학생 모델 v0 학습(11장) — EuroSAT seed 1,000장으로 작은 CNN 을 GPU 에서 학습하고 ONNX 로 내보낸다.

모델: conv 4단(16·32·64·64 채널, BN·ReLU, 앞 3단 뒤 2×2 풀링) → 전역 평균 풀링(64차원 임베딩) → 선형 10클래스
ONNX 입력 image float32 [N,64,64,3](0~255, HWC 그대로). 정규화·축 바꾸기를 그래프 안에 넣어 엣지가 픽셀만 넘기게 한다
ONNX 출력 logits [N,10], embedding [N,64](11장 다양성 선별에 쓴다)
평가: test 2,700장을 원본과 손상(noise·blur·brightness × 강도 1~5, 시드 고정)으로 잰다
결과: S3 datasets/eurosat/models/student-<tag>/{model.onnx,metrics.json}, 마지막 줄 RESULT {...}
  python train_student.py --tag v0 [--extra s3키.npz ...] [--picks s3키.json]
    --extra 는 12·13장의 추가 라벨(npz)
    --picks 는 11장 엣지 선별 목록(JSON {"items": [{site, idx, kind, severity, seed, seq}, ...]}).
            스트림 npz 와 corrupt.py 로 엣지 카메라 sim 이 낸 영상을 그대로 다시 만들고 참 라벨(오라클)을 붙인다
            항목에 label 이 있으면 그 라벨을 쓴다(12장 Teacher 자동 라벨·검수 라벨)
"""
import argparse
import io
import json
import os
import sys
import time

import boto3
import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F

sys.path.insert(0, os.path.dirname(__file__))
from corrupt import KINDS, corrupt  # noqa: E402

S3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3.data.svc:8333"))
BUCKET = "datasets"
MEAN = torch.tensor([87.8, 96.9, 103.9])   # EuroSAT RGB 대략값(0~255). 정확할 필요는 없다
STD = torch.tensor([51.9, 34.9, 29.3])


def load_picks(key: str) -> tuple[np.ndarray, np.ndarray]:
    items = json.loads(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read())["items"]
    streams: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    xs, ys = [], []
    for it in items:
        if it["site"] not in streams:
            streams[it["site"]] = load(f"eurosat/v1/stream-{it['site']}.npz")
        x, y = streams[it["site"]]
        img = x[it["idx"]]
        if it["kind"] != "none" and it["severity"] > 0:   # camera_sim.py 와 같은 난수(SEED, seq)
            img = corrupt(img[None], it["kind"], it["severity"], np.random.default_rng([it["seed"], it["seq"]]))[0]
        xs.append(img)
        ys.append(int(it["label"]) if "label" in it else int(y[it["idx"]]))   # 12장: 파이프라인 라벨(Teacher·검수)
    return np.stack(xs).astype(np.uint8), np.asarray(ys, dtype=np.int64)


def load(key: str) -> tuple[np.ndarray, np.ndarray]:
    z = np.load(io.BytesIO(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
    return z["x"], z["y"]


class Student(nn.Module):
    def __init__(self, n_classes: int = 10) -> None:
        super().__init__()
        ch = [3, 16, 32, 64, 64]
        self.blocks = nn.ModuleList(nn.Sequential(nn.Conv2d(ch[i], ch[i + 1], 3, padding=1, bias=False),
                                                  nn.BatchNorm2d(ch[i + 1]), nn.ReLU()) for i in range(4))
        self.fc = nn.Linear(64, n_classes)
        self.register_buffer("mean", MEAN.view(1, 3, 1, 1))
        self.register_buffer("std", STD.view(1, 3, 1, 1))

    def forward(self, image: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
        x = (image.permute(0, 3, 1, 2) - self.mean) / self.std
        for i, b in enumerate(self.blocks):
            x = b(x)
            if i < 3:
                x = F.max_pool2d(x, 2)
        emb = x.mean((2, 3))
        return self.fc(emb), emb


def augment(x: torch.Tensor) -> torch.Tensor:
    """NHWC float. 좌우·상하 뒤집기와 90도 회전(위성 영상은 방향이 없다)."""
    if torch.rand(1) < 0.5:
        x = x.flip(2)
    if torch.rand(1) < 0.5:
        x = x.flip(1)
    return torch.rot90(x, int(torch.randint(0, 4, (1,))), (1, 2))


@torch.no_grad()
def accuracy(model: nn.Module, x: np.ndarray, y: np.ndarray, dev: str) -> float:
    model.eval()
    correct = 0
    for i in range(0, len(x), 512):
        logits, _ = model(torch.from_numpy(x[i:i + 512]).float().to(dev))
        correct += (logits.argmax(1).cpu().numpy() == y[i:i + 512]).sum()
    return round(float(correct / len(x)), 4)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--extra", nargs="*", default=[])
    ap.add_argument("--picks", default="")
    ap.add_argument("--epochs", type=int, default=120)
    ap.add_argument("--seed", type=int, default=0)
    a = ap.parse_args()
    torch.manual_seed(a.seed)
    np.random.seed(a.seed)
    dev = "cuda" if torch.cuda.is_available() else "cpu"
    t0 = time.perf_counter()
    xs, ys = load("eurosat/v1/seed.npz")
    for k in a.extra:
        xe, ye = load(k)
        xs, ys = np.concatenate([xs, xe]), np.concatenate([ys, ye])
    n_picks = 0
    if a.picks:
        xe, ye = load_picks(a.picks)
        n_picks = len(xe)
        xs, ys = np.concatenate([xs, xe]), np.concatenate([ys, ye])
    xt, yt = load("eurosat/v1/test.npz")
    model = Student().to(dev)
    opt = torch.optim.AdamW(model.parameters(), lr=3e-3, weight_decay=5e-4)
    steps = a.epochs * ((len(xs) + 127) // 128)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, max_lr=3e-3, total_steps=steps)
    X, Y = torch.from_numpy(xs).float().to(dev), torch.from_numpy(ys).to(dev)
    t1 = time.perf_counter()
    for ep in range(a.epochs):
        model.train()
        perm = torch.randperm(len(X), device=dev)
        for i in range(0, len(X), 128):
            idx = perm[i:i + 128]
            logits, _ = model(augment(X[idx]))
            loss = F.cross_entropy(logits, Y[idx], label_smoothing=0.05)
            opt.zero_grad()
            loss.backward()
            opt.step()
            sched.step()
    t_train = time.perf_counter() - t1
    rng = np.random.default_rng(123)
    acc = {"clean": accuracy(model, xt, yt, dev)}
    for kind in KINDS:
        acc[kind] = [accuracy(model, corrupt(xt, kind, s, rng), yt, dev) for s in range(1, 6)]
    # ONNX 내보내기(CPU 로 옮겨서)
    model = model.cpu().eval()
    buf = io.BytesIO()
    torch.onnx.export(model, (torch.zeros(1, 64, 64, 3),), buf, input_names=["image"], output_names=["logits", "embedding"],
                      dynamic_axes={"image": {0: "N"}, "logits": {0: "N"}, "embedding": {0: "N"}}, opset_version=18, dynamo=False)
    onnx_bytes = buf.getvalue()
    prefix = f"eurosat/models/student-{a.tag}"
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/model.onnx", Body=onnx_bytes)
    metrics = {"tag": a.tag, "train_rows": int(len(xs)), "extra": a.extra, "picks": a.picks, "n_picks": n_picks, "epochs": a.epochs, "seed": a.seed,
               "params": sum(p.numel() for p in model.parameters()), "onnx_bytes": len(onnx_bytes),
               "device": torch.cuda.get_device_name(0) if dev == "cuda" else "cpu",
               "accuracy": acc, "seconds": {"load": round(t1 - t0, 2), "train": round(t_train, 2),
                                            "total": round(time.perf_counter() - t0, 2)},
               "torch": torch.__version__}
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/metrics.json", Body=json.dumps(metrics, ensure_ascii=False, indent=2).encode())
    print("RESULT " + json.dumps(metrics, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
