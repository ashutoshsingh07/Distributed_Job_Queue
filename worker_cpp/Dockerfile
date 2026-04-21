FROM ubuntu:22.04 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    cmake ninja-build g++ pkg-config \
    libhiredis-dev git ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY CMakeLists.txt .
COPY src/ ./src/

RUN cmake -B build -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build --parallel $(nproc)

# ─── Runtime image (minimal) ──────────────────────────────────────────────────
FROM ubuntu:22.04
RUN apt-get update && apt-get install -y --no-install-recommends \
    libhiredis0.14 \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /build/build/worker /usr/local/bin/worker

ENV REDIS_HOST=redis
ENV REDIS_PORT=6379
ENV QUEUE_KEY=jobs:pending
ENV DLQ_KEY=jobs:dead_letter
ENV WORKER_ID=cpp-worker-1

CMD ["/usr/local/bin/worker"]
