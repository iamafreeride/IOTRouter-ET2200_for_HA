FROM rust:1.90-bookworm AS builder
WORKDIR /build
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY static ./static
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates tzdata && rm -rf /var/lib/apt/lists/*
COPY --from=builder /build/target/release/et2200-for-ha /usr/local/bin/et2200-for-ha
ENV RUST_LOG=info
ENTRYPOINT ["/usr/local/bin/et2200-for-ha"]
