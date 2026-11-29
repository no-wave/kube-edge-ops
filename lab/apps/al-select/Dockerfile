# 엣지 능동 학습 선별기(11장)
#   docker build --platform linux/arm64 -t cl-al-ops/al-select:0.1.1 lab/apps/al-select
#   lab/apps/push-image.sh cl-al-ops/al-select:0.1.1 apps/al-select:0.1.1
FROM python:3.13-slim
RUN pip install --no-cache-dir numpy==2.5.5 tritonclient[http]==2.74.0 paho-mqtt==2.2.0 prometheus-client==0.26.0
WORKDIR /app
COPY al_select.py .
USER 65534
CMD ["python", "-u", "al_select.py"]
