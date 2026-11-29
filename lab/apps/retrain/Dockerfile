# 엣지 경량 재학습(edge-retrain) 이미지 — Mac 에서 arm64 로 빌드해 중앙 Zot 에 올린다
#   docker build --platform linux/arm64 -t cl-al-ops/edge-retrain:0.1.1 lab/apps/retrain
#   lab/apps/push-image.sh cl-al-ops/edge-retrain:0.1.1 apps/edge-retrain:0.1.1
FROM python:3.13-slim
RUN pip install --no-cache-dir numpy==2.5.5 onnx==1.23.2 paho-mqtt==2.2.0 prometheus-client==0.26.0
WORKDIR /app
COPY edge_retrain.py .
USER 65534
CMD ["python", "-u", "edge_retrain.py"]
