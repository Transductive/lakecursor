# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS builder
WORKDIR /work
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo build --release --locked && cp target/release/lakewatch /lakewatch

FROM debian:bookworm-slim
RUN mkdir -p /data && chown 10001:10001 /data
COPY --from=builder /lakewatch /usr/local/bin/lakewatch
USER 10001:10001
WORKDIR /data
ENV LAKEWATCH_HTTP=0.0.0.0:7878 LAKEWATCH_GRPC=0.0.0.0:50051
EXPOSE 7878 50051
ENTRYPOINT ["lakewatch"]
