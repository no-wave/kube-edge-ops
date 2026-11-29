"""5장 저장소 확인 — SeaweedFS S3 와 Qdrant 에 넣고 꺼내 본다.

중앙 적재 앱 파드 안에서 돈다(S3 키는 파드의 Secret 환경 변수에서 읽는다).
  Mac: kubectl -n data exec -i deploy/ingest -- python - < lab/code/ch05/store_smoke.py
  출력의 STORE {...} 줄을 lab/results/ch05/store_smoke.json 로 옮긴다(store_smoke_run.py)
S3: 1 MiB 객체 N 개를 올리고 내려받아 체크섬을 대조한다.
Qdrant: 384차원 무작위 벡터 10,000개를 넣고, 질의 100개의 top-10 을 전수 탐색 정답과 비교한다(recall@10).
"""
import hashlib
import json
import os
import time

import boto3
import numpy as np
from qdrant_client import QdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams

N_OBJ, OBJ_MB = 64, 1
DIM, N_VEC, N_Q, K = 384, 10_000, 100, 10

s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], region_name="us-east-1")
bucket = "ch05-smoke"
if bucket not in [b["Name"] for b in s3.list_buckets().get("Buckets", [])]:
    s3.create_bucket(Bucket=bucket)
rng = np.random.default_rng(0)
blobs = [rng.bytes(OBJ_MB << 20) for _ in range(N_OBJ)]
t0 = time.perf_counter()
for i, b in enumerate(blobs):
    s3.put_object(Bucket=bucket, Key=f"obj/{i:03d}", Body=b)
put_s = time.perf_counter() - t0
t0 = time.perf_counter()
ok = sum(hashlib.sha256(s3.get_object(Bucket=bucket, Key=f"obj/{i:03d}")["Body"].read()).digest()
         == hashlib.sha256(b).digest() for i, b in enumerate(blobs))
get_s = time.perf_counter() - t0
for i in range(N_OBJ):
    s3.delete_object(Bucket=bucket, Key=f"obj/{i:03d}")

q = QdrantClient(url=os.environ["QDRANT_URL"], timeout=60)
col = "ch05_smoke"
if q.collection_exists(col):
    q.delete_collection(col)
q.create_collection(col, vectors_config=VectorParams(size=DIM, distance=Distance.COSINE))
X = rng.standard_normal((N_VEC, DIM)).astype(np.float32)
X /= np.linalg.norm(X, axis=1, keepdims=True)
t0 = time.perf_counter()
for s in range(0, N_VEC, 1000):
    q.upsert(col, [PointStruct(id=i, vector=X[i].tolist()) for i in range(s, s + 1000)], wait=True)
upsert_s = time.perf_counter() - t0
Q = rng.standard_normal((N_Q, DIM)).astype(np.float32)
Q /= np.linalg.norm(Q, axis=1, keepdims=True)
truth = np.argsort(-(Q @ X.T), axis=1)[:, :K]
lat, hits = [], 0
for j in range(N_Q):
    t0 = time.perf_counter()
    res = q.query_points(col, query=Q[j].tolist(), limit=K).points
    lat.append((time.perf_counter() - t0) * 1000)
    hits += len({p.id for p in res} & set(truth[j].tolist()))
info = q.get_collection(col)
q.delete_collection(col)
lat.sort()

print("STORE " + json.dumps({
    "s3": {"objects": N_OBJ, "object_mib": OBJ_MB, "put_mib_per_s": round(N_OBJ * OBJ_MB / put_s, 1),
           "get_mib_per_s": round(N_OBJ * OBJ_MB / get_s, 1), "checksum_ok": ok},
    "qdrant": {"dim": DIM, "points": N_VEC, "upsert_points_per_s": round(N_VEC / upsert_s),
               "queries": N_Q, "k": K, "recall_at_k": round(hits / (N_Q * K), 4),
               "query_ms_p50": round(lat[N_Q // 2], 2), "query_ms_p95": round(lat[int(N_Q * .95)], 2),
               "indexed_vectors": info.indexed_vectors_count, "status": str(info.status)},
}))
