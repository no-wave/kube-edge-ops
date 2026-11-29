"""엣지 센서 생성기 — 합성 다채널 센서 값을 엣지 로컬 MQTT 에 낸다.

토픽 TOPIC(기본 sensors/<센서 id>), QoS 1. 8장 지표만 올리기 모드는 브리지가 넘기지 않는 local/sensors/<센서 id> 를 쓴다. 메시지 하나에 채널 값 전부를 담는다.
본문: {"site", "run", "sensor", "seq", "ts_ns", "values": [...]}
  - seq 는 0 부터 1씩 늘어 중앙에서 유실·중복·순서를 셀 수 있다
  - ts_ns 는 엣지 시계 기준 발행 시각이다
드리프트 주입(7장): seq 가 DRIFT_AT 에 이르면 DRIFT_CH 채널에 DRIFT_KIND 를 건다. 그 순간 DRIFT {...} 한 줄을 찍는다
  mean   평균 이동: 값 + DRIFT_MAG
  var    분산 증가: 잡음 표준편차 0.1 × DRIFT_MAG
  stuck  센서 고장: 주입 직전 값에 고정
고장 구간과 늦게 오는 라벨(9장, FAULTS=1): FAULT_START 뒤로 고장 구간을 시드 고정으로 띄엄띄엄 넣는다
  구간 사이 간격은 지수 분포(평균 FAULT_GAP 건), 길이는 FAULT_LEN_MIN~MAX 건, 종류는 mean·var·stuck 중 하나, 채널 2~4개
  구간마다 FAULT {...} 한 줄을 찍는다(정답)
  라벨은 LABEL_TOPIC(기본 local/labels/<센서 id>)에 늦게 낸다. 지연은 로그정규 분포(중앙값·sigma), DELAY_CAP_S 에서 자른다
    qc     공정 검사 결과. LABEL_SEG 건 구간마다 하나. 고장 구간과 겹치면 fault, 아니면 normal. 지연 중앙값 QC_MED_S
    maint  정비 기록. 고장 구간 하나마다 그 구간 전체에 fault. 지연 중앙값 MAINT_MED_S
  라벨 본문: {"site","run","sensor","kind","label","fault_kind","seq_start","seq_end","event_end_ts_ns","label_ts_ns","delay_s"}
  COUNT 건을 다 낸 뒤에도 남은 라벨을 다 낼 때까지 기다린다
  LABELS=1 이면 고장 없이 qc 라벨만 낸다(10장). DRIFT_* 로 넣은 영구 변화는 정상(normal)으로 라벨한다
"""
import heapq
import json
import math
import os
import random
import time

import paho.mqtt.client as mqtt

SITE = os.environ["SITE"]
RUN = os.environ.get("RUN_ID", "run")
SENSOR = os.environ.get("SENSOR_ID", "s0")
RATE = float(os.environ.get("RATE", "20"))        # 초당 메시지
COUNT = int(os.environ.get("COUNT", "0"))         # 0 이면 끝없이
CHANNELS = int(os.environ.get("CHANNELS", "8"))
HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
SEED = int(os.environ.get("SEED", "0"))
DRIFT_AT = int(os.environ.get("DRIFT_AT", "-1"))   # -1 이면 주입하지 않는다
DRIFT_KIND = os.environ.get("DRIFT_KIND", "mean")
DRIFT_CH = [int(c) for c in os.environ.get("DRIFT_CH", "0,1,2,3").split(",") if c != ""]
DRIFT_MAG = float(os.environ.get("DRIFT_MAG", "0.5"))
TOPIC = os.environ.get("TOPIC", f"sensors/{SENSOR}")
FAULTS = os.environ.get("FAULTS", "0") == "1"
LABELS = FAULTS or os.environ.get("LABELS", "0") == "1"   # 10장: 고장 없이 qc 라벨만 낸다(영구 드리프트를 정상으로 확인)
FAULT_START = int(os.environ.get("FAULT_START", "2400"))
FAULT_GAP = float(os.environ.get("FAULT_GAP", "1200"))
FAULT_LEN_MIN = int(os.environ.get("FAULT_LEN_MIN", "200"))
FAULT_LEN_MAX = int(os.environ.get("FAULT_LEN_MAX", "600"))
LABEL_TOPIC = os.environ.get("LABEL_TOPIC", f"local/labels/{SENSOR}")
LABEL_SEG = int(os.environ.get("LABEL_SEG", "200"))
QC_MED_S = float(os.environ.get("QC_MED_S", "20"))
QC_SIGMA = float(os.environ.get("QC_SIGMA", "0.5"))
MAINT_MED_S = float(os.environ.get("MAINT_MED_S", "90"))
MAINT_SIGMA = float(os.environ.get("MAINT_SIGMA", "0.6"))
DELAY_CAP_S = float(os.environ.get("DELAY_CAP_S", "400"))


def fault_plan(count: int) -> list[dict]:
    """고장 구간 목록(정답). 생성기 값 난수와 섞이지 않게 따로 시드를 쓴다."""
    r = random.Random(SEED * 1000 + 7)
    plan, seq = [], FAULT_START
    while True:
        seq += int(r.expovariate(1 / FAULT_GAP))
        length = r.randint(FAULT_LEN_MIN, FAULT_LEN_MAX)
        if seq + length >= count:
            return plan
        kind = r.choice(["mean", "var", "stuck"])
        chans = sorted(r.sample(range(CHANNELS), r.randint(2, 4)))
        mag = {"mean": round(r.uniform(0.5, 1.0), 2), "var": 3.0, "stuck": 0.0}[kind]
        plan.append({"start": seq, "end": seq + length - 1, "kind": kind, "channels": chans, "mag": mag})
        seq += length


def main() -> None:
    rng = random.Random(SEED)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"sim-{SITE}-{RUN}", protocol=mqtt.MQTTv311)
    client.max_inflight_messages_set(1000)
    client.max_queued_messages_set(0)
    client.connect(HOST, 1883, keepalive=30)
    client.loop_start()

    topic = TOPIC
    period = 1.0 / RATE
    t_next = time.monotonic()
    seq = 0
    infos = []
    stuck = [0.0] * CHANNELS
    plan = fault_plan(COUNT if COUNT else 10**9) if FAULTS else []
    for f in plan:
        print("FAULT " + json.dumps(f), flush=True)
    lrng = random.Random(SEED * 1000 + 13)
    pending: list = []   # (발행 예정 시각, 순번, 라벨 본문)
    n_labels = 0
    fstuck: dict = {}

    def schedule(kind: str, label: str, fkind, s0: int, s1: int, end_ts: int) -> None:
        nonlocal n_labels
        med, sig = (QC_MED_S, QC_SIGMA) if kind == "qc" else (MAINT_MED_S, MAINT_SIGMA)
        delay = min(DELAY_CAP_S, med * math.exp(lrng.gauss(0, sig)))
        body = {"site": SITE, "run": RUN, "sensor": SENSOR, "kind": kind, "label": label, "fault_kind": fkind,
                "seq_start": s0, "seq_end": s1, "event_end_ts_ns": end_ts, "delay_s": round(delay, 3)}
        heapq.heappush(pending, (time.time() + delay, n_labels, body))
        n_labels += 1

    def flush_labels() -> None:
        while pending and pending[0][0] <= time.time():
            _, _, body = heapq.heappop(pending)
            body["label_ts_ns"] = time.time_ns()
            infos.append(client.publish(LABEL_TOPIC, json.dumps(body, separators=(",", ":")), qos=1))
    print(f"START site={SITE} run={RUN} rate={RATE} count={COUNT} topic={topic}", flush=True)
    while COUNT == 0 or seq < COUNT:
        t = seq * period
        drift = 0 <= DRIFT_AT <= seq
        values = []
        for c in range(CHANNELS):
            noise = 0.1 * (DRIFT_MAG if drift and DRIFT_KIND == "var" and c in DRIFT_CH else 1.0)
            v = math.sin(2 * math.pi * (t / 60 + c / CHANNELS)) + rng.gauss(0, noise)
            if drift and c in DRIFT_CH:
                if DRIFT_KIND == "mean":
                    v += DRIFT_MAG
                elif DRIFT_KIND == "stuck":
                    v = stuck[c]
            values.append(round(v, 4))
        cur = next((f for f in plan if f["start"] <= seq <= f["end"]), None)
        if cur:
            for c in cur["channels"]:
                if cur["kind"] == "mean":
                    values[c] = round(values[c] + cur["mag"], 4)
                elif cur["kind"] == "var":
                    # 잡음만 키운다: 신호 성분을 빼고 잡음을 mag 배로
                    sig = math.sin(2 * math.pi * (t / 60 + c / CHANNELS))
                    values[c] = round(sig + (values[c] - sig) * cur["mag"], 4)
                elif cur["kind"] == "stuck":
                    values[c] = fstuck.setdefault((cur["start"], c), values[c])
        if not drift:
            stuck = values[:]
        ts_ns = time.time_ns()
        if seq == DRIFT_AT:
            print("DRIFT " + json.dumps({"seq": seq, "ts_ns": ts_ns, "kind": DRIFT_KIND, "channels": DRIFT_CH,
                                         "mag": DRIFT_MAG}), flush=True)
        body = {"site": SITE, "run": RUN, "sensor": SENSOR, "seq": seq, "ts_ns": ts_ns, "values": values}
        infos.append(client.publish(topic, json.dumps(body, separators=(",", ":")), qos=1))
        if LABELS:
            if (seq + 1) % LABEL_SEG == 0:
                s0 = seq + 1 - LABEL_SEG
                hit = next((f for f in plan if f["start"] <= seq and f["end"] >= s0), None)
                schedule("qc", "fault" if hit else "normal", hit["kind"] if hit else None, s0, seq, ts_ns)
            done = next((f for f in plan if f["end"] == seq), None)
            if done:
                schedule("maint", "fault", done["kind"], done["start"], done["end"], ts_ns)
            flush_labels()
        seq += 1
        t_next += period
        delay = t_next - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        if len(infos) > 5000:
            infos = [i for i in infos if not i.is_published()]
    while pending:
        time.sleep(0.05)
        flush_labels()
    for i in infos:
        i.wait_for_publish(timeout=30)
    print("DONE " + json.dumps({"site": SITE, "run": RUN, "sent": seq, "labels": n_labels}), flush=True)
    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
