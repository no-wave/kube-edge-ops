"""EdgeCore 기본 설정을 이 실습 환경에 맞게 고친다.

엣지는 SSH 터널을 거쳐 host.docker.internal 로 CloudCore 에 붙는다.
입력: 기본 설정 경로, 출력 경로. 값은 환경 변수에서 읽는다.
"""
import os
import sys

import yaml

src, dst = sys.argv[1], sys.argv[2]
with open(src, encoding="utf-8") as f:
    cfg = yaml.safe_load(f)

host = os.environ["CLOUD_HOST"]
node = os.environ["NODE_NAME"]
m = cfg["modules"]

# 클라우드 연결: websocket(10000), 인증서 발급(10002), 스트림(10004)
hub = m["edgeHub"]
hub["httpServer"] = f"https://{host}:10002"
hub["websocket"]["server"] = f"{host}:10000"
hub["quic"]["enable"] = False
hub["token"] = os.environ["EDGE_TOKEN"]
m["edgeStream"]["enable"] = True
m["edgeStream"]["server"] = f"{host}:10004"

# 노드 이름과 라벨
edged = m["edged"]
edged["hostnameOverride"] = node
labels = {"cl-al-ops/site": node}
for kv in filter(None, os.environ.get("NODE_LABELS", "").split(",")):
    k, v = kv.split("=", 1)
    labels[k] = v
edged["nodeLabels"] = labels
edged["tailoredKubeletConfig"]["cgroupDriver"] = "cgroupfs"

# MQTT 는 EdgeCore 내장 브로커를 쓴다(5장에서 EMQX Edge 로 바꾼다)
m["eventBus"]["mqttMode"] = 0

with open(dst, "w", encoding="utf-8") as f:
    yaml.safe_dump(cfg, f, sort_keys=False)
