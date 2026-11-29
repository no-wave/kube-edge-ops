# 엣지 드리프트 감지(select) 이미지 — Mac 에서 arm64 로 빌드해 중앙 Zot 에 올린다(엣지는 미러로 받는다)
#   docker build --platform linux/arm64 -t cl-al-ops/select:0.2.0 lab/apps/select
#   lab/apps/push-image.sh cl-al-ops/select:0.2.0 apps/select:0.2.0
#   river 0.27.0 은 2026-11-13 배포라 2주가 안 돼 0.26.1 을 쓴다
FROM python:3.13-slim
RUN pip install --no-cache-dir numpy==2.5.5 scipy==1.18.1 onnxruntime==1.32.0 river==0.26.1 \
      paho-mqtt==2.2.0 prometheus-client==0.26.0
WORKDIR /app
COPY select_drift.py .
USER 65534
CMD ["python", "-u", "select_drift.py"]
