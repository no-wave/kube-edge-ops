# 중앙 드리프트 감시 이미지 — H200 서버에서 amd64 로 빌드해 k3d 에 넣는다(install-observe.sh 가 한다)
#   evidently 0.7.23 은 pandas 3 과 맞지 않아(infer_dtype_from_object 제거) pandas 2.3.3 으로 고정한다
FROM python:3.13-slim
RUN pip install --no-cache-dir evidently==0.7.23 pandas==2.3.3 confluent-kafka==2.16.2 prometheus-client==0.26.0
WORKDIR /app
COPY drift_monitor.py .
USER 65534
CMD ["python", "-u", "drift_monitor.py"]
