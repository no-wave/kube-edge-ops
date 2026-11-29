# 엣지 SLM 서버(16장) — llama.cpp b12329(2026-11-12) 를 소스에서 빌드한 CPU 판 llama-server
#   ghcr.io/ggml-org/llama.cpp 의 빌드 번호 태그를 찾지 못해 같은 태그를 소스로 빌드한다. 웹 UI(HF 버킷에서 받는다)는 넣지 않는다
#   docker build --platform linux/arm64 -t cl-al-ops/llama-cpp:b12329 lab/apps/llama-cpp
#   lab/apps/push-image.sh cl-al-ops/llama-cpp:b12329 apps/llama-cpp:b12329
# 같은 Dockerfile 의 build 단계를 서버에서 쓰면(--target build) convert_hf_to_gguf.py 와 llama-quantize 도 있다
FROM debian:13-slim AS build
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates cmake build-essential libcurl4-openssl-dev \
    python3 python3-pip python3-venv && rm -rf /var/lib/apt/lists/*
RUN git clone --depth 1 --branch b12329 https://github.com/ggml-org/llama.cpp /src
WORKDIR /src
RUN cmake -B build -DGGML_NATIVE=OFF -DLLAMA_CURL=OFF -DLLAMA_OPENSSL=OFF -DLLAMA_USE_PREBUILT_UI=OFF -DLLAMA_BUILD_TESTS=OFF -DLLAMA_BUILD_EXAMPLES=OFF \
      -DLLAMA_BUILD_SERVER=ON -DBUILD_SHARED_LIBS=OFF -DCMAKE_BUILD_TYPE=Release \
 && cmake --build build -j"$(nproc)" --target llama-server llama-quantize

FROM debian:13-slim
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 curl ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/build/bin/llama-server /usr/local/bin/llama-server
USER 65534
ENTRYPOINT ["llama-server"]
