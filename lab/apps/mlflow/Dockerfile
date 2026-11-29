# 중앙 MLflow 서버 이미지 — H200 서버에서 빌드해 k3d 에 넣는다
#   공식 이미지에는 S3 아티팩트 저장소용 boto3 가 없어 따로 만든다
FROM python:3.13-slim
RUN pip install --no-cache-dir mlflow==3.18.0 boto3==1.44.12
USER 65534
