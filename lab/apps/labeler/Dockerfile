# 엣지 라벨 조인(labeler) 이미지 — Mac 에서 arm64 로 빌드해 중앙 Zot 에 올린다
#   docker build --platform linux/arm64 -t cl-al-ops/labeler:0.1.0 lab/apps/labeler
#   lab/apps/push-image.sh cl-al-ops/labeler:0.1.0 apps/labeler:0.1.0
FROM python:3.13-slim
RUN pip install --no-cache-dir paho-mqtt==2.2.0 prometheus-client==0.26.0
WORKDIR /app
COPY labeler.py .
USER 65534
CMD ["python", "-u", "labeler.py"]
