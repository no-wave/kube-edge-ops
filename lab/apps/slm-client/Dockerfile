# 엣지 SLM 시험 클라이언트(16장 0.1.0, 17장 0.2.0 은 CONDS·경험 규칙집 추가) — 빌드 맥락은 lab/ 다
#   docker build --platform linux/arm64 -t cl-al-ops/slm-client:0.2.0 -f lab/apps/slm-client/Dockerfile lab
#   lab/apps/push-image.sh cl-al-ops/slm-client:0.2.0 apps/slm-client:0.2.0
FROM python:3.13-slim
WORKDIR /app
COPY code/ch15/tasks.py apps/judge/l0.py apps/judge/l1.py code/ch16/memory_eval.py apps/slm-client/slm_client.py ./
USER 65534
CMD ["python", "-u", "slm_client.py"]
