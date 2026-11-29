# 12장 자동 라벨 워커·검수 봇 — H200 서버에서 amd64 로 빌드해 k3d 에 넣는다
#   docker build -t cl-al-ops/autolabel:0.1.0 lab/apps/autolabel
#   k3d image import -c cl-al-ops cl-al-ops/autolabel:0.1.0
FROM python:3.13-slim
RUN pip install --no-cache-dir numpy==2.5.5 pillow==13.0.0 confluent-kafka==2.16.2 tritonclient[http]==2.74.0
WORKDIR /app
COPY lsapi.py autolabel.py annotator.py ./
USER 65534
CMD ["python", "-u", "autolabel.py"]
