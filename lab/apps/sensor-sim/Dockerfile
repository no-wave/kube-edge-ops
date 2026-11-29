# 엣지 센서 생성기 이미지 — Mac 에서 arm64 로 빌드해 중앙 Zot 에 올린다(0.1.0 은 5장, 0.2.0 은 7장 드리프트 주입, 0.2.1 은 8장 TOPIC, 0.3.0 은 9장 고장 구간·지연 라벨, 0.4.0 은 10장 LABELS)
#   docker build -t cl-al-ops/sensor-sim:0.4.0 lab/apps/sensor-sim
#   lab/apps/push-image.sh cl-al-ops/sensor-sim:0.4.0 apps/sensor-sim:0.4.0   (엣지는 Zot 미러로 받는다)
FROM python:3.13-slim
RUN pip install --no-cache-dir paho-mqtt==2.2.0
WORKDIR /app
COPY sensor_sim.py .
USER 65534
CMD ["python", "-u", "sensor_sim.py"]
