# 엣지 shadow 평가기(14장)
#   docker build --platform linux/arm64 -t cl-al-ops/shadow-eval:0.1.1 lab/apps/shadow-eval
#   lab/apps/push-image.sh cl-al-ops/shadow-eval:0.1.1 apps/shadow-eval:0.1.1
FROM python:3.13-slim
RUN pip install --no-cache-dir numpy==2.5.5 paho-mqtt==2.2.0 prometheus-client==0.26.0
WORKDIR /app
COPY shadow_eval.py .
USER 65534
CMD ["python", "-u", "shadow_eval.py"]
