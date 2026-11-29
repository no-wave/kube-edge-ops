# 엣지 카메라 시뮬레이터(11장) — 빌드 문맥은 lab/ 이다(4부 공용 corrupt.py 를 그대로 쓴다)
#   lab/code/ch11/fetch_stream.sh 로 스트림 npz 를 lab/apps/camera-sim/data/ 에 받은 뒤
#   docker build --platform linux/arm64 -f lab/apps/camera-sim/Dockerfile -t cl-al-ops/camera-sim:0.2.0 lab
#   lab/apps/push-image.sh cl-al-ops/camera-sim:0.2.0 apps/camera-sim:0.2.0
FROM python:3.13-slim
RUN pip install --no-cache-dir numpy==2.5.5 paho-mqtt==2.2.0
WORKDIR /app
COPY apps/camera-sim/data/stream-site-a.npz apps/camera-sim/data/stream-site-b.npz /data/
COPY code/ch11/corrupt.py apps/camera-sim/camera_sim.py ./
USER 65534
CMD ["python", "-u", "camera_sim.py"]
