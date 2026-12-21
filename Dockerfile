# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS toolchain
WORKDIR /work
# The same task runner runs on the host, in the Java builder and in benchmark sidecars.
FROM toolchain AS tasks
COPY xtask/ .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo build --locked && cp target/debug/xtask /xtask

FROM debian:bookworm-slim AS task-runner
COPY --from=tasks /xtask /usr/local/bin/xtask
ENTRYPOINT ["xtask"]

FROM maven:3.9-eclipse-temurin-17 AS java-tasks
COPY --from=tasks /xtask /usr/local/bin/xtask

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

# The local PostgreSQL check runs the same integration binary on a private network.
FROM test AS postgres-test
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    --mount=from=tasks,source=/xtask,target=/usr/local/bin/xtask \
    xtask service-test
ENTRYPOINT ["/service", "--ignored", "postgres_"]

FROM builder AS release
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo build --release --locked && cp target/release/lakewatch /lakewatch

FROM builder AS server-notices
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=from=tasks,source=/xtask,target=/usr/local/bin/xtask \
    xtask server-notices

FROM debian:bookworm-slim
COPY --from=server-notices /notices /usr/share/doc/lakewatch/dependencies
COPY LICENSE NOTICE licenses/Apache-2.0.txt /usr/share/doc/lakewatch/
COPY static/marks/README.md /usr/share/doc/lakewatch/static/marks/
RUN mkdir -p /data && chown 10001:10001 /data
COPY --from=release /lakewatch /usr/local/bin/lakewatch
USER 10001:10001
WORKDIR /data
ENV LAKEWATCH_HTTP=0.0.0.0:7878 LAKEWATCH_GRPC=0.0.0.0:50051
EXPOSE 7878 50051
ENTRYPOINT ["lakewatch"]
