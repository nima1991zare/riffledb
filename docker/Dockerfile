FROM rust:1.79 AS builder

WORKDIR /app

RUN apt-get update && apt-get install -y \
    clang \
    lld \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN cargo build --release --workspace

FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /app/target/release/riffledb /usr/local/bin/
COPY --from=builder /app/target/release/riffledb-bench /usr/local/bin/

EXPOSE 5433

VOLUME ["/data"]

ENTRYPOINT ["riffledb"]
CMD ["--data-dir", "/data", "--bind", "0.0.0.0:5433"]