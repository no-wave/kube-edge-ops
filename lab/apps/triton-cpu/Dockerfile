# 엣지용 Triton CPU 경량 이미지(11장)
# NGC 전체 이미지(arm64 압축 10.4GB, 풀면 28GB)에서 서버 바이너리와 ONNX Runtime 백엔드만 옮긴다
# GPU 는 쓰지 않지만 libtritonserver·onnxruntime 백엔드가 libcudart·libcupti·libdcgm 에 링크돼 있어 함께 옮긴다
FROM nvcr.io/nvidia/tritonserver:26.10-py3 AS full

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends \
      libb64-0d libnuma1 libxml2 libcurl4t64 libssl3t64 zlib1g libicu74 libre2-10 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=full /opt/tritonserver/bin/tritonserver /opt/tritonserver/bin/tritonserver
COPY --from=full /opt/tritonserver/lib /opt/tritonserver/lib
COPY --from=full /opt/tritonserver/backends/onnxruntime/libtriton_onnxruntime.so \
                 /opt/tritonserver/backends/onnxruntime/libonnxruntime.so.1.30.0 \
                 /opt/tritonserver/backends/onnxruntime/LICENSE /opt/tritonserver/backends/onnxruntime/
COPY --from=full /usr/local/cuda/targets/sbsa-linux/lib/libcudart.so.13.4.92 \
                 /usr/local/cuda/targets/sbsa-linux/lib/libcupti.so.2026.3.1 \
                 /lib/aarch64-linux-gnu/libdcgm.so.4.7.1 /opt/deps/
RUN cd /opt/tritonserver/backends/onnxruntime && ln -s libonnxruntime.so.1.30.0 libonnxruntime.so.1 \
    && cd /opt/deps && ln -s libcudart.so.13.4.92 libcudart.so.13 && ln -s libcupti.so.2026.3.1 libcupti.so.13 \
    && ln -s libdcgm.so.4.7.1 libdcgm.so.4 && echo /opt/deps > /etc/ld.so.conf.d/triton-deps.conf && ldconfig
ENV PATH=/opt/tritonserver/bin:$PATH
ENTRYPOINT ["tritonserver"]
