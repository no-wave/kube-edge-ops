"""중앙 자동 라벨 워커(12장) — 엣지 후보를 Teacher(Triton GPU)로 라벨링하고 확신이 낮은 것만 사람 검수로 보낸다.

입력: Kafka vision-candidates, 소비 그룹 labeling(11장 backpressure 가 이 그룹의 lag 로 엣지 업로드를 조인다)
  배치(BATCH 건 또는 BATCH_WAIT_MS)로 모아 Teacher 에 보낸다
라우팅: Teacher 최대 확률 conf ≥ TAU → 자동 라벨(source teacher)
        conf < TAU → Label Studio 작업(사전 주석: Teacher 예측). 사람(12장은 검수 봇)이 고른 클래스가 라벨(source human)
출력: Kafka vision-labeled. 본문은 후보와 같은 꼴(헤더 JSON 한 줄 + b"\\n" + 원시 픽셀)
  헤더에 label, source, teacher{pred, conf}, 후보 헤더(엣지 학생 예측·선별 점수·gt 등)를 싣는다
  gt 는 측정용이다(자동 라벨 정확도를 재려고 그대로 넘긴다. 라우팅에는 쓰지 않는다)
오프셋은 그 배치의 자동 라벨 쓰기와 검수 작업 생성이 끝난 뒤 커밋한다(최소 한 번)
검수 결과 수집: COLLECT_S 마다 Label Studio 에서 주석이 달린 작업을 찾아 내보내고 작업 meta.exported 를 표시한다
로그: AUTO·HUMAN_TASK·HUMAN_LABEL 한 줄씩
"""
import base64
import io
import json
import os
import threading
import time

import numpy as np
import tritonclient.http as th
from confluent_kafka import Consumer, Producer
from PIL import Image

import lsapi

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "bus-kafka-bootstrap.data.svc:9092")
IN_TOPIC = os.environ.get("IN_TOPIC", "vision-candidates")
OUT_TOPIC = os.environ.get("OUT_TOPIC", "vision-labeled")
GROUP = os.environ.get("GROUP", "labeling")
TRITON = os.environ.get("TRITON_URL", "teacher.hitl.svc:8000")
TAU = float(os.environ.get("TAU", "0.9"))
BATCH = int(os.environ.get("BATCH", "64"))
BATCH_WAIT = float(os.environ.get("BATCH_WAIT_MS", "200")) / 1e3
COLLECT_S = float(os.environ.get("COLLECT_S", "5"))

producer = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True, "linger.ms": 5})


def softmax(z: np.ndarray) -> np.ndarray:
    e = np.exp(z - z.max(1, keepdims=True))
    return e / e.sum(1, keepdims=True)


def emit(head: dict, img: bytes) -> None:
    producer.produce(OUT_TOPIC, key=head["site"].encode(), value=json.dumps(head, separators=(",", ":")).encode() + b"\n" + img)


def png_uri(img: bytes) -> str:
    buf = io.BytesIO()
    Image.fromarray(np.frombuffer(img, np.uint8).reshape(64, 64, 3)).save(buf, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()


def collect_loop(pid: int) -> None:
    """주석이 달린 검수 작업을 vision-labeled 로 내보낸다."""
    while True:
        time.sleep(COLLECT_S)
        try:
            page = 1
            while True:
                res = lsapi.call("GET", f"/api/tasks/?project={pid}&page={page}&page_size=200&fields=all")
                tasks = res.get("tasks", [])
                for t in tasks:
                    meta = t.get("meta") or {}
                    anns = [a for a in t.get("annotations", []) if not a.get("was_cancelled")]
                    if meta.get("exported") or not anns:
                        continue
                    a = anns[-1]
                    choice = a["result"][0]["value"]["choices"][0]
                    head = {**t["data"]["candidate"], "label": lsapi.CLASSES.index(choice), "source": "human",
                            "teacher": t["data"]["teacher"], "ls_task": t["id"], "ls_annotation": a["id"],
                            "human_t_ns": time.time_ns(), "task_created": t["created_at"], "annotated": a["created_at"],
                            "lead_time_s": a.get("lead_time")}
                    img = base64.b64decode(t["data"]["image"].split(",", 1)[1])
                    px = np.asarray(Image.open(io.BytesIO(img)).convert("RGB"), dtype=np.uint8).tobytes()
                    emit(head, px)
                    producer.flush(10)
                    lsapi.call("PATCH", f"/api/tasks/{t['id']}", {"meta": {**meta, "exported": True}})
                    print("HUMAN_LABEL " + json.dumps({k: head[k] for k in ("run", "site", "seq", "label", "gt", "ls_task",
                                                                             "task_created", "annotated", "lead_time_s",
                                                                             "human_t_ns")}), flush=True)
                if len(tasks) < 200:
                    break
                page += 1
        except Exception as e:  # 검수 서버가 잠깐 안 될 때는 다음 주기에 다시 본다
            print("COLLECT_ERROR " + repr(e)[:300], flush=True)


def main() -> None:
    cli = th.InferenceServerClient(TRITON, connection_timeout=10, network_timeout=60)
    while True:
        try:
            if cli.is_model_ready("teacher"):
                break
        except Exception:
            pass
        time.sleep(2)
    pid = lsapi.project_id()
    threading.Thread(target=collect_loop, args=(pid,), daemon=True).start()
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": GROUP, "enable.auto.commit": False,
                  "auto.offset.reset": "earliest", "max.partition.fetch.bytes": 4 * 1024 * 1024})
    c.subscribe([IN_TOPIC])
    print("START " + json.dumps({"tau": TAU, "batch": BATCH, "project": pid, "group": GROUP}), flush=True)
    while True:
        msgs = c.consume(BATCH, timeout=BATCH_WAIT)
        msgs = [m for m in msgs if not m.error()]
        if not msgs:
            continue
        items = []
        for m in msgs:
            head, _, img = m.value().partition(b"\n")
            h = json.loads(head)
            h.pop("emb", None)
            items.append((h, img, dict(m.headers() or [])))
        x = np.stack([np.frombuffer(img, np.uint8).reshape(64, 64, 3) for _, img, _ in items]).astype(np.float32)
        inp = th.InferInput("image", list(x.shape), "FP32")
        inp.set_data_from_numpy(x, binary_data=True)
        t0 = time.perf_counter()
        p = softmax(cli.infer("teacher", [inp], outputs=[th.InferRequestedOutput("logits", binary_data=True)])
                    .as_numpy("logits").astype(np.float64))
        infer_ms = round((time.perf_counter() - t0) * 1e3, 2)
        now = time.time_ns()
        for i, (h, img, hdr) in enumerate(items):
            pred, conf = int(p[i].argmax()), float(p[i].max())
            teacher = {"pred": pred, "conf": round(conf, 4), "probs": np.round(p[i], 4).tolist()}
            base = {"run": h.get("run"), "site": h["site"], "seq": h["seq"], "gt": h.get("gt"), "student_pred": h.get("pred"),
                    "kind": h.get("kind"), "severity": h.get("severity"), "teacher_pred": pred, "conf": round(conf, 4),
                    "batch": len(items), "infer_ms": infer_ms, "t_ns": now,
                    "ingest_ts_ns": int(hdr.get("ingest_ts_ns", b"0")), "select_t_ns": h.get("select_t_ns")}
            if conf >= TAU:
                emit({**h, "label": pred, "source": "teacher", "teacher": teacher, "label_t_ns": now}, img)
                print("AUTO " + json.dumps(base, separators=(",", ":")), flush=True)
            else:
                task = {"data": {"image": png_uri(img), "candidate": h, "teacher": teacher},
                        "predictions": [{"model_version": "teacher", "score": conf, "result": [
                            {"from_name": "label", "to_name": "image", "type": "choices",
                             "value": {"choices": [lsapi.CLASSES[pred]]}}]}]}
                r = lsapi.call("POST", f"/api/projects/{pid}/import?return_task_ids=true", [task])
                print("HUMAN_TASK " + json.dumps({**base, "ls_task": (r.get("task_ids") or [None])[0]}, separators=(",", ":")),
                      flush=True)
        producer.flush(10)
        c.commit(asynchronous=False)


if __name__ == "__main__":
    main()
