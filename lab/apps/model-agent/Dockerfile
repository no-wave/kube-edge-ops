# syntax=docker/dockerfile:1.7
# 엣지 모델 에이전트 이미지 — Mac 에서 arm64 로 빌드해 중앙 Zot 에 올린다(엣지는 미러로 받는다)
#   docker build --platform linux/arm64 -t cl-al-ops/model-agent:0.3.0 lab/apps/model-agent
#   lab/apps/push-image.sh cl-al-ops/model-agent:0.3.0 apps/model-agent:0.3.0
FROM python:3.13-slim
ADD --checksum=sha256:0791fc200831563e498638d30e8ee8aac20ad1da2610760120fe3f770e12a8a4 \
    https://github.com/oras-project/oras/releases/download/v1.4.0/oras_1.4.0_linux_arm64.tar.gz /tmp/oras.tgz
ADD --checksum=sha256:bbb2ebc765f483cf9fac42da8763dddc2b55b350ee12ea0c44a520a6d6d52334 \
    https://github.com/sigstore/cosign/releases/download/v3.1.6/cosign-linux-arm64 /usr/local/bin/cosign
RUN tar -xzf /tmp/oras.tgz -C /usr/local/bin oras && rm /tmp/oras.tgz && chmod 755 /usr/local/bin/cosign /usr/local/bin/oras \
 && pip install --no-cache-dir onnxruntime==1.32.0 numpy==2.5.5
WORKDIR /app
COPY agent.py .
CMD ["python", "-u", "agent.py"]
