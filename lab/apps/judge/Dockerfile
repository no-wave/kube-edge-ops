# 15장 검증 계단 이미지 — L0 검증기, L1 judge 워커, 계단 실행 드라이버를 한 이미지에 담는다
#   H200 서버에서 amd64 로 빌드해 k3d 에 넣는다(install-judge.sh 가 한다)
#   빌드 맥락에는 lab/apps/judge/*.py 와 lab/code/ch15/{tasks,ladder_run}.py 가 함께 있어야 한다(sync-judge.sh 가 모은다)
FROM python:3.13-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2
WORKDIR /app
COPY tasks.py l0.py l1.py worker.py ladder_run.py ./
USER 65534
CMD ["python", "-u", "worker.py"]
