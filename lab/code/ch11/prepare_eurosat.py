"""EuroSAT RGB 분할(4부 공용) — S3 datasets/eurosat/EuroSAT_RGB.zip 을 받아 시드 고정으로 나눈다.

  test         클래스마다 270장(2,700장). 중앙 평가 전용, 엣지에 가지 않는다
  seed         클래스마다 100장(1,000장). 학생 v0 학습용 초기 라벨
  stream-a/b   나머지 23,300장을 반씩. 엣지 카메라 sim 이 흘린다(라벨은 측정용으로만 들고 간다)
결과: S3 datasets/eurosat/v1/{test,seed,stream-site-a,stream-site-b}.npz(x uint8 [N,64,64,3], y int64) + manifest.json
클러스터 안 Job 에서 돈다(lab/code/ch11/k8s/jobs.yaml 의 eurosat-prepare)
"""
import hashlib
import io
import json
import os
import zipfile

import boto3
import numpy as np
from PIL import Image

S3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ENDPOINT", "http://s3.data.svc:8333"))
BUCKET, PREFIX = "datasets", "eurosat/v1"
TEST_PER_CLASS, SEED_PER_CLASS = 270, 100


def main() -> None:
    raw = S3.get_object(Bucket=BUCKET, Key="eurosat/EuroSAT_RGB.zip")["Body"].read()
    zf = zipfile.ZipFile(io.BytesIO(raw))
    names = sorted(n for n in zf.namelist() if n.lower().endswith(".jpg"))
    classes = sorted({n.split("/")[-2] for n in names})
    xs, ys = [], []
    for n in names:
        xs.append(np.asarray(Image.open(io.BytesIO(zf.read(n))).convert("RGB"), dtype=np.uint8))
        ys.append(classes.index(n.split("/")[-2]))
    x, y = np.stack(xs), np.asarray(ys, dtype=np.int64)
    rng = np.random.default_rng(0)
    parts = {"test": [], "seed": [], "stream": []}
    for c in range(len(classes)):
        idx = rng.permutation(np.flatnonzero(y == c))
        parts["test"] += idx[:TEST_PER_CLASS].tolist()
        parts["seed"] += idx[TEST_PER_CLASS:TEST_PER_CLASS + SEED_PER_CLASS].tolist()
        parts["stream"] += idx[TEST_PER_CLASS + SEED_PER_CLASS:].tolist()
    stream = rng.permutation(parts.pop("stream"))
    half = len(stream) // 2
    parts["stream-site-a"], parts["stream-site-b"] = stream[:half].tolist(), stream[half:].tolist()
    manifest = {"source": "Zenodo 7711810 EuroSAT_RGB.zip (MIT)", "zip_md5": hashlib.md5(raw).hexdigest(),
                "classes": classes, "shape": list(x.shape[1:]), "total": len(y), "parts": {}}
    for name, idx in parts.items():
        idx = np.asarray(sorted(idx) if name in ("test", "seed") else idx)
        buf = io.BytesIO()
        np.savez_compressed(buf, x=x[idx], y=y[idx])
        S3.put_object(Bucket=BUCKET, Key=f"{PREFIX}/{name}.npz", Body=buf.getvalue())
        manifest["parts"][name] = {"n": len(idx), "bytes": buf.tell(),
                                   "per_class": np.bincount(y[idx], minlength=len(classes)).tolist()}
    S3.put_object(Bucket=BUCKET, Key=f"{PREFIX}/manifest.json", Body=json.dumps(manifest, ensure_ascii=False, indent=2).encode())
    print("MANIFEST " + json.dumps(manifest, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
