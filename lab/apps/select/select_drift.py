"""엣지 드리프트 감지(select) — 엣지 로컬 MQTT 의 센서 메시지로 드리프트를 엣지에서 판정하고 지표만 올린다.

검출기 세 가지(센서·실행(run)별)
  psi    최근 WINDOW 건 창을 STEP 건마다 기준(seq 0~REF_ROWS-1)과 비교. 열별 PSI ≥ PSI_THR 인 열 비율 ≥ SHARE 면 드리프트
         구간은 Evidently 와 같게 기준·현재를 합친 범위를 Sturges 규칙 등폭 구간으로 나눈다(빈 칸은 1e-4)
  ks     같은 창에서 열별 2표본 K-S p < KS_ALPHA 인 열 비율 ≥ SHARE 면 드리프트
  adwin  메시지마다 6장 모델(센서 오토인코더, ONNX)의 재구성 오차를 ADWIN(river, delta=ADWIN_DELTA)에 넣는다
         사인 신호를 모델이 지운 잔차라 분산 증가처럼 분포 폭에 묻히는 변화도 바로 드러난다
판정은 실행마다 처음 한 번만 걸린다(래치). DETECT {...} 한 줄을 찍고 지표를 1 로 둔다
지표(127.0.0.1:9102/metrics, hostNetwork). 엣지 Prometheus Agent 가 긁어 remote write 한다
  edge_select_drift{sensor,run,detector}          0/1
  edge_select_drift_seq{sensor,run,detector}      처음 판정한 창(또는 메시지)의 seq
  edge_select_share{sensor,run,detector}          psi·ks 의 드리프트 열 비율(마지막 창)
  edge_select_ae_score{sensor,run}                최근 창 평균 재구성 오차
  edge_select_messages_total{sensor}
  edge_select_alarm_ratio{sensor,run}             최근 ALARM_WINDOW 건 중 점수가 모델 카드 임계값을 넘은 비율(10장 canary 건강 지표)
  edge_select_model_info{digest}                  지금 쓰는 모델(1)
모델: MODEL_DIR/current/model.onnx(6장 에이전트가 고른 버전). MODEL_CHECK_S(2초)마다 current 링크를 보고 바뀌면 다시 읽는다
  모델이 바뀌면 오경보율 창을 비운다(옛 모델 점수와 섞지 않는다)
감지 이벤트: DETECT 때 EVENT_TOPIC(local/events/drift)에도 같은 본문을 QoS 1 로 낸다(10장 엣지 재학습이 구독한다)
"""
import json
import os
import time
from collections import deque
from pathlib import Path

import numpy as np
import onnxruntime as ort
import paho.mqtt.client as mqtt
from prometheus_client import Counter, Gauge, start_http_server
from river.drift import ADWIN
from scipy.stats import ks_2samp

HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
TOPICS = [t for t in os.environ.get("TOPICS", "sensors/#,local/sensors/#").split(",") if t]
REF_ROWS = int(os.environ.get("REF_ROWS", "2400"))
WINDOW = int(os.environ.get("WINDOW", "1200"))
STEP = int(os.environ.get("STEP", "200"))
PSI_THR = float(os.environ.get("PSI_THR", "0.1"))
KS_ALPHA = float(os.environ.get("KS_ALPHA", "0.01"))
SHARE = float(os.environ.get("SHARE", "0.5"))
ADWIN_DELTA = float(os.environ.get("ADWIN_DELTA", "0.002"))
MODEL_DIR = Path(os.environ.get("MODEL_DIR", "/var/lib/cl-al-ops/models"))
PORT = int(os.environ.get("METRICS_PORT", "9102"))
NODE = os.environ.get("NODE_NAME", "edge")
MODEL_CHECK_S = float(os.environ.get("MODEL_CHECK_S", "2"))
ALARM_WINDOW = int(os.environ.get("ALARM_WINDOW", "200"))
EVENT_TOPIC = os.environ.get("EVENT_TOPIC", "local/events/drift")

L = ["sensor", "run", "detector"]
DRIFT = Gauge("edge_select_drift", "드리프트 판정(래치)", L)
DRIFT_SEQ = Gauge("edge_select_drift_seq", "처음 판정한 seq", L)
SHARE_G = Gauge("edge_select_share", "드리프트 열 비율(마지막 창)", L)
AE = Gauge("edge_select_ae_score", "최근 창 평균 재구성 오차", ["sensor", "run"])
MSGS = Counter("edge_select_messages", "받은 센서 메시지", ["sensor"])
ALARM = Gauge("edge_select_alarm_ratio", "최근 창 임계값 초과 비율", ["sensor", "run"])
MODEL_INFO = Gauge("edge_select_model_info", "지금 쓰는 모델", ["digest"])
publisher: list = []   # MQTT 클라이언트(감지 이벤트용)


def psi(ref: np.ndarray, cur: np.ndarray) -> float:
    edges = np.histogram_bin_edges(np.concatenate([ref, cur]), bins="sturges")
    p = np.histogram(ref, edges)[0] / len(ref)
    q = np.histogram(cur, edges)[0] / len(cur)
    p = np.where(p == 0, 1e-4, p)
    q = np.where(q == 0, 1e-4, q)
    return float(np.sum((q - p) * np.log(q / p)))


class Model:
    def __init__(self) -> None:
        self.digest, self.sess, self.checked, self.threshold, self.gen = None, None, 0.0, None, 0

    def refresh(self) -> None:
        if time.time() - self.checked < MODEL_CHECK_S:
            return
        self.checked = time.time()
        cur = MODEL_DIR / "current"
        try:
            digest = os.readlink(cur)
        except OSError:
            return
        if digest != self.digest:
            self.sess = ort.InferenceSession(str(cur / "model.onnx"), providers=["CPUExecutionProvider"])
            try:
                self.threshold = float(json.loads((cur / "card.json").read_text())["threshold"])
            except (OSError, KeyError, ValueError):
                self.threshold = None
            if self.digest:
                MODEL_INFO.remove(self.digest)
            MODEL_INFO.labels(digest).set(1)
            self.digest = digest
            self.gen += 1
            print("MODEL " + json.dumps({"t_ns": time.time_ns(), "digest": digest, "threshold": self.threshold}), flush=True)

    def score(self, row: list[float]) -> float | None:
        if self.sess is None:
            return None
        return float(self.sess.run(None, {"x": np.asarray([row], dtype=np.float32)})[0][0])


class Run:
    def __init__(self, sensor: str, run: str) -> None:
        self.sensor, self.run = sensor, run
        self.ref_rows: list[list[float]] = []
        self.ref: np.ndarray | None = None
        self.win: deque = deque(maxlen=WINDOW)
        self.scores: deque = deque(maxlen=WINDOW)
        self.adwin = ADWIN(delta=ADWIN_DELTA)
        self.fired: dict[str, int] = {}
        self.count = 0
        self.alarms: deque = deque(maxlen=ALARM_WINDOW)
        self.gen = 0
        # 7장 중앙과 같은 창(seq 3599, 3799, …)에서 평가한다
        self.next_eval = REF_ROWS + WINDOW


def detect(r: Run, detector: str, seq: int, ts_ns: int, **extra) -> None:
    if detector in r.fired:
        return
    r.fired[detector] = seq
    DRIFT.labels(r.sensor, r.run, detector).set(1)
    DRIFT_SEQ.labels(r.sensor, r.run, detector).set(seq)
    body = json.dumps({"t_ns": time.time_ns(), "node": NODE, "sensor": r.sensor, "run": r.run,
                       "detector": detector, "seq": seq, "edge_ts_ns": ts_ns, **extra})
    print("DETECT " + body, flush=True)
    if publisher:
        publisher[0].publish(EVENT_TOPIC, body, qos=1)


def evaluate(r: Run, seq: int, ts_ns: int) -> None:
    cur = np.asarray(r.win, dtype=np.float64)
    t0 = time.perf_counter()
    psis = [psi(r.ref[:, c], cur[:, c]) for c in range(cur.shape[1])]
    t1 = time.perf_counter()
    kss = [float(ks_2samp(r.ref[:, c], cur[:, c]).pvalue) for c in range(cur.shape[1])]
    t2 = time.perf_counter()
    share = {"psi": sum(v >= PSI_THR for v in psis) / len(psis), "ks": sum(v < KS_ALPHA for v in kss) / len(kss)}
    for d, v in share.items():
        SHARE_G.labels(r.sensor, r.run, d).set(v)
        if v >= SHARE:
            detect(r, d, seq, ts_ns, share=v)
    if r.scores:
        AE.labels(r.sensor, r.run).set(float(np.mean(r.scores)))
    print("EVAL " + json.dumps({"t_ns": time.time_ns(), "sensor": r.sensor, "run": r.run, "seq": seq,
                                "psi": [round(v, 4) for v in psis], "ks_p": [round(v, 5) for v in kss],
                                "share": share, "psi_ms": round((t1 - t0) * 1e3, 2), "ks_ms": round((t2 - t1) * 1e3, 2),
                                "ae_mean": round(float(np.mean(r.scores)), 5) if r.scores else None}), flush=True)


def main() -> None:
    start_http_server(PORT, addr="127.0.0.1")
    model = Model()
    model.refresh()
    runs: dict[tuple[str, str], Run] = {}

    def on_message(client, userdata, msg) -> None:
        b = json.loads(msg.payload)
        key = (b["sensor"], b["run"])
        r = runs.get(key)
        if r is None:
            r = runs[key] = Run(*key)
        seq, ts_ns, row = b["seq"], b["ts_ns"], b["values"]
        MSGS.labels(b["sensor"]).inc()
        r.count += 1
        if r.ref is None:
            r.ref_rows.append(row)
            if len(r.ref_rows) >= REF_ROWS:
                r.ref = np.asarray(r.ref_rows, dtype=np.float64)
                r.ref_rows = []
        r.win.append(row)
        s = model.score(row)
        if s is not None:
            if r.gen != model.gen:
                r.alarms.clear()
                r.gen = model.gen
            if model.threshold is not None:
                r.alarms.append(s > model.threshold)
                if r.count % 20 == 0 and r.alarms:
                    ALARM.labels(r.sensor, r.run).set(sum(r.alarms) / len(r.alarms))
            r.scores.append(s)
            r.adwin.update(s)
            if r.adwin.drift_detected:
                detect(r, "adwin", seq, ts_ns, score=round(s, 5), width=r.adwin.width)
        if r.ref is not None and r.count >= r.next_eval:
            evaluate(r, seq, ts_ns)
            r.next_eval = r.count + STEP

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge-select-{NODE}", protocol=mqtt.MQTTv311)
    publisher.append(client)
    client.on_message = on_message
    client.on_connect = lambda c, u, f, rc, p: [c.subscribe(t, qos=0) for t in TOPICS]
    client.connect(HOST, 1883, keepalive=30)
    client.loop_start()
    print("START " + json.dumps({"topics": TOPICS, "ref": REF_ROWS, "window": WINDOW, "step": STEP,
                                 "psi_thr": PSI_THR, "ks_alpha": KS_ALPHA, "share": SHARE, "adwin_delta": ADWIN_DELTA}), flush=True)
    while True:
        model.refresh()
        time.sleep(0.5)


if __name__ == "__main__":
    main()
