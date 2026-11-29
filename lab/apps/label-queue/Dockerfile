# 라벨 큐 앱(11장: 백프레셔 제어, 라벨링 자리표시) — H200 서버에서 amd64 로 빌드해 k3d 에 넣는다
#   docker build -t cl-al-ops/label-queue:0.1.0 lab/apps/label-queue
#   k3d image import -c cl-al-ops cl-al-ops/label-queue:0.1.0
FROM python:3.13-slim
RUN pip install --no-cache-dir paho-mqtt==2.2.0 confluent-kafka==2.16.2
WORKDIR /app
COPY backpressure.py label_sink.py ./
USER 65534
CMD ["python", "-u", "backpressure.py"]
