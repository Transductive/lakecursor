# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS toolchain
WORKDIR /work
FROM toolchain AS lint
RUN rustup component add clippy

FROM toolchain AS builder
COPY Cargo.toml Cargo.lock build.rs ./
COPY src src
COPY static static
COPY templates templates
COPY proto proto
FROM lint AS test
COPY --from=builder /work /work
COPY tests tests
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo clippy --locked --all-targets -- -D warnings && cargo test --locked

FROM builder AS release
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo build --release --locked && cp target/release/lakewatch /lakewatch

FROM debian:bookworm-slim
RUN mkdir -p /data && chown 10001:10001 /data
COPY --from=release /lakewatch /usr/local/bin/lakewatch
USER 10001:10001
WORKDIR /data
ENV LAKEWATCH_HTTP=0.0.0.0:7878 LAKEWATCH_GRPC=0.0.0.0:50051
EXPOSE 7878 50051
ENTRYPOINT ["lakewatch"]
