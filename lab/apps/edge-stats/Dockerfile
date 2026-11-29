# 엣지 요약 지표 이미지 — Mac 에서 arm64 로 빌드해 중앙 Zot 에 올린다(엣지는 미러로 받는다)
#   docker build --platform linux/arm64 -t cl-al-ops/edge-stats:0.1.0 lab/apps/edge-stats
#   lab/apps/push-image.sh cl-al-ops/edge-stats:0.1.0 apps/edge-stats:0.1.0
FROM python:3.13-slim
RUN pip install --no-cache-dir paho-mqtt==2.2.0 prometheus-client==0.26.0
WORKDIR /app
COPY edge_stats.py .
USER 65534
CMD ["python", "-u", "edge_stats.py"]
