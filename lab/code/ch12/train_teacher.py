"""중앙 Teacher 학습(12장) — 중앙 보관 라벨 풀로 큰 CNN 을 손상 증강과 함께 GPU 에서 학습하고 ONNX 로 내보낸다.

중앙 보관 라벨 풀: 각 사이트 스트림에서 카메라 sim 이 내보내지 않는 영상
  카메라는 SEED(site-a 11, site-b 12) 순열의 앞 POOL_SKIP(4,800)장만 쓴다. 그 뒤 6,850장씩 13,700장이 풀이다
  (4부 실습은 카메라 시드와 4,800장 이하를 지킨다. 어기면 Teacher 가 본 영상이 엣지 스트림에 섞인다)
모델: ResNet 꼴(채널 64·128·256·256, 잔차 블록 2개씩) 5,205,066 파라미터(ONNX 20.8MB), 출력 logits [N,10]
증강: 뒤집기·90도 회전 + 배치의 3/4 에 손상(noise·blur·brightness, 강도 1~5 무작위. corrupt.py 표를 GPU 로 옮긴 것)
결과: S3 datasets/eurosat/models/teacher-<tag>/{model.onnx,metrics.json}
      Triton 저장소 S3 datasets/triton/teacher/{config.pbtxt, 1/model.onnx}(--publish)
  python train_teacher.py --tag t1 --publish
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
from corrupt import BLUR, BRIGHT, KINDS, SIGMA, corrupt  # noqa: E402

S3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3.data.svc:8333"))
BUCKET = "datasets"
CAM_SEED = {"site-a": 11, "site-b": 12}
POOL_SKIP = 4800
MEAN = torch.tensor([87.8, 96.9, 103.9])
STD = torch.tensor([51.9, 34.9, 29.3])
CONFIG = """name: "teacher"
platform: "onnxruntime_onnx"
max_batch_size: 256
input [ { name: "image", data_type: TYPE_FP32, dims: [ 64, 64, 3 ] } ]
output [ { name: "logits", data_type: TYPE_FP32, dims: [ 10 ] } ]
instance_group [ { kind: KIND_GPU, count: 1 } ]
dynamic_batching { max_queue_delay_microseconds: 5000 }
"""


def load(key: str) -> tuple[np.ndarray, np.ndarray]:
    z = np.load(io.BytesIO(S3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
    return z["x"], z["y"]


def pool() -> tuple[np.ndarray, np.ndarray]:
    xs, ys = [], []
    for site, seed in CAM_SEED.items():
        x, y = load(f"eurosat/v1/stream-{site}.npz")
        order = np.random.default_rng(seed).permutation(len(x))   # camera_sim.py 와 같은 순열
        idx = order[POOL_SKIP:]
        xs.append(x[idx]); ys.append(y[idx])
    return np.concatenate(xs), np.concatenate(ys)


class Block(nn.Module):
    def __init__(self, cin: int, cout: int, stride: int) -> None:
        super().__init__()
        self.c1 = nn.Conv2d(cin, cout, 3, stride, 1, bias=False); self.b1 = nn.BatchNorm2d(cout)
        self.c2 = nn.Conv2d(cout, cout, 3, 1, 1, bias=False); self.b2 = nn.BatchNorm2d(cout)
        self.sc = nn.Sequential() if stride == 1 and cin == cout else nn.Sequential(
            nn.Conv2d(cin, cout, 1, stride, bias=False), nn.BatchNorm2d(cout))

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return F.relu(self.b2(self.c2(F.relu(self.b1(self.c1(x))))) + self.sc(x))


class Teacher(nn.Module):
    def __init__(self, n: int = 10) -> None:
        super().__init__()
        self.stem = nn.Sequential(nn.Conv2d(3, 64, 3, 1, 1, bias=False), nn.BatchNorm2d(64), nn.ReLU())
        ch, layers, cin = [64, 128, 256, 256], [], 64
        for i, c in enumerate(ch):
            layers += [Block(cin, c, 1 if i == 0 else 2), Block(c, c, 1)]
            cin = c
        self.layers = nn.Sequential(*layers)
        self.fc = nn.Linear(256, n)
        self.register_buffer("mean", MEAN.view(1, 3, 1, 1))
        self.register_buffer("std", STD.view(1, 3, 1, 1))

    def forward(self, image: torch.Tensor) -> torch.Tensor:
        x = (image.permute(0, 3, 1, 2) - self.mean) / self.std
        return self.fc(self.layers(self.stem(x)).mean((2, 3)))


def gpu_blur(x: torch.Tensor, s: float) -> torch.Tensor:
    """x NHWC float. corrupt.py 의 _blur 와 같은 가우스 커널(반지름 3σ, reflect)."""
    r = max(1, int(3 * s + 0.5))
    t = torch.arange(-r, r + 1, device=x.device, dtype=x.dtype)
    k = torch.exp(-t ** 2 / (2 * s * s)); k = k / k.sum()
    y = x.permute(0, 3, 1, 2)
    c = y.shape[1]
    y = F.conv2d(F.pad(y, (r, r, 0, 0), mode="reflect"), k.view(1, 1, 1, -1).repeat(c, 1, 1, 1), groups=c)
    y = F.conv2d(F.pad(y, (0, 0, r, r), mode="reflect"), k.view(1, 1, -1, 1).repeat(c, 1, 1, 1), groups=c)
    return y.permute(0, 2, 3, 1)


def augment(x: torch.Tensor) -> torch.Tensor:
    if torch.rand(1) < 0.5:
        x = x.flip(2)
    if torch.rand(1) < 0.5:
        x = x.flip(1)
    x = torch.rot90(x, int(torch.randint(0, 4, (1,))), (1, 2))
    n = len(x)
    q = n // 4
    out = [x[:q]]
    for i, kind in enumerate(KINDS):     # 4등분: 원본·noise·blur·brightness
        part = x[q * (i + 1): q * (i + 2) if i < 2 else n]
        sev = int(torch.randint(1, 6, (1,)))
        if kind == "noise":
            part = part + torch.randn_like(part) * SIGMA[sev]
        elif kind == "blur":
            part = gpu_blur(part, BLUR[sev])
        else:
            part = part + BRIGHT[sev]
        out.append(part.clamp(0, 255))
    return torch.cat(out)


@torch.no_grad()
def predict(model: nn.Module, x: np.ndarray, dev: str) -> np.ndarray:
    model.eval()
    return np.concatenate([F.softmax(model(torch.from_numpy(x[i:i + 512]).float().to(dev)), 1).cpu().numpy()
                           for i in range(0, len(x), 512)])


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tag", required=True)
    ap.add_argument("--epochs", type=int, default=40)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--publish", action="store_true")
    a = ap.parse_args()
    torch.manual_seed(a.seed)
    dev = "cuda"
    t0 = time.perf_counter()
    xs, ys = pool()
    xt, yt = load("eurosat/v1/test.npz")
    model = Teacher().to(dev).to(memory_format=torch.channels_last)
    opt = torch.optim.SGD(model.parameters(), lr=0.1, momentum=0.9, weight_decay=5e-4, nesterov=True)
    bs = 256
    steps = a.epochs * ((len(xs) + bs - 1) // bs)
    sched = torch.optim.lr_scheduler.OneCycleLR(opt, max_lr=0.1, total_steps=steps)
    X, Y = torch.from_numpy(xs).float().to(dev), torch.from_numpy(ys).to(dev)
    t1 = time.perf_counter()
    for ep in range(a.epochs):
        model.train()
        perm = torch.randperm(len(X), device=dev)
        for i in range(0, len(X), bs):
            idx = perm[i:i + bs]
            with torch.autocast("cuda", dtype=torch.bfloat16):
                loss = F.cross_entropy(model(augment(X[idx])), Y[idx], label_smoothing=0.05)
            opt.zero_grad(set_to_none=True)
            loss.backward()
            opt.step()
            sched.step()
    t_train = time.perf_counter() - t1
    rng = np.random.default_rng(123)
    acc = {"clean": round(float((predict(model, xt, dev).argmax(1) == yt).mean()), 4)}
    for kind in KINDS:
        acc[kind] = [round(float((predict(model, corrupt(xt, kind, s, rng), dev).argmax(1) == yt).mean()), 4) for s in range(1, 6)]
    model = model.cpu().eval().to(memory_format=torch.contiguous_format)
    buf = io.BytesIO()
    torch.onnx.export(model, (torch.zeros(1, 64, 64, 3),), buf, input_names=["image"], output_names=["logits"],
                      dynamic_axes={"image": {0: "N"}, "logits": {0: "N"}}, opset_version=18, dynamo=False)
    onnx_bytes = buf.getvalue()
    prefix = f"eurosat/models/teacher-{a.tag}"
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/model.onnx", Body=onnx_bytes)
    metrics = {"tag": a.tag, "pool_rows": int(len(xs)), "epochs": a.epochs, "seed": a.seed,
               "params": sum(p.numel() for p in model.parameters()), "onnx_bytes": len(onnx_bytes),
               "device": torch.cuda.get_device_name(0), "accuracy": acc,
               "mCA": round(float(np.mean([v for k in KINDS for v in acc[k]])), 4),
               "seconds": {"load": round(t1 - t0, 2), "train": round(t_train, 2), "total": round(time.perf_counter() - t0, 2)},
               "torch": torch.__version__}
    S3.put_object(Bucket=BUCKET, Key=f"{prefix}/metrics.json", Body=json.dumps(metrics, ensure_ascii=False, indent=2).encode())
    if a.publish:
        S3.put_object(Bucket=BUCKET, Key="triton/teacher/config.pbtxt", Body=CONFIG.encode())
        S3.put_object(Bucket=BUCKET, Key="triton/teacher/1/model.onnx", Body=onnx_bytes)
    print("RESULT " + json.dumps(metrics, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
