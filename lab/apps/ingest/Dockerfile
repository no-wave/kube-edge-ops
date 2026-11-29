# 중앙 적재 앱 이미지 — H200 서버에서 amd64 로 빌드해 k3d 에 넣는다
#   docker build -t cl-al-ops/ingest:0.1.0 lab/apps/ingest
#   k3d image import -c cl-al-ops cl-al-ops/ingest:0.1.0
FROM python:3.13-slim
RUN pip install --no-cache-dir paho-mqtt==2.2.0 confluent-kafka==2.16.2 boto3==1.44.12 qdrant-client==1.20.0
WORKDIR /app
COPY ingest.py .
USER 65534
CMD ["python", "-u", "ingest.py"]
