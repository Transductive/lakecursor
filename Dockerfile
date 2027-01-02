# syntax=docker/dockerfile:1
FROM rust:1.100.1-bookworm@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d AS toolchain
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

FROM maven:3.10.2-eclipse-temurin-17@sha256:cb68835291225380732f90c768c79c4e7eec338c8b017e170af9d62c90478e69 AS java-tasks
COPY --from=tasks /xtask /usr/local/bin/xtask

FROM toolchain AS lint
RUN rustup component add clippy

FROM scratch AS sources
WORKDIR /work
COPY Cargo.toml Cargo.lock build.rs ./
COPY src src
COPY static static
COPY templates templates
COPY proto proto
FROM lint AS test
COPY --from=sources /work /work
COPY tests tests
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    cargo clippy --locked --all-targets -- -D warnings && cargo test --locked && \
    cargo check --locked --no-default-features

# The local PostgreSQL check runs the same integration binary on a private network.
FROM test AS postgres-test
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    --mount=from=tasks,source=/xtask,target=/usr/local/bin/xtask \
    xtask service-test
ENTRYPOINT ["/service", "--ignored", "postgres_"]

# Keep the compiler and protoc on Debian. Only the service targets static musl.
FROM toolchain AS container-builder
RUN apt-get update -qq && apt-get install -y --no-install-recommends musl-tools && \
    echo "$(uname -m)-unknown-linux-musl" > /musl-target && rustup target add "$(cat /musl-target)" && \
    mkdir -p /data /runtime/tmp && chmod 1777 /runtime/tmp
COPY --from=sources /work /work

FROM container-builder AS release
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/work/target \
    target="$(cat /musl-target)" && \
    TARGET_CC=musl-gcc cargo build --profile container --locked --target "$target" && \
    cp "target/$target/container/lakecursor" /lakecursor

FROM container-builder AS server-notices
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=from=tasks,source=/xtask,target=/usr/local/bin/xtask \
    CARGO_BUILD_TARGET="$(cat /musl-target)" xtask server-notices && \
    tar -czf /dependencies.tar.gz -C /notices .

FROM scratch AS lakecursor
LABEL org.opencontainers.image.source="https://github.com/Transductive/lakecursor"
COPY --from=server-notices /dependencies.tar.gz /usr/share/doc/lakecursor/
COPY licenses/musl/COPYRIGHT /usr/share/doc/lakecursor/musl/
COPY LICENSE NOTICE licenses/Apache-2.0.txt /usr/share/doc/lakecursor/
COPY static/design/CSS-LICENSE.txt static/design/fonts/*-OFL.txt /usr/share/doc/lakecursor/static/design/
COPY static/marks/README.md /usr/share/doc/lakecursor/static/marks/
COPY --from=release /runtime/ /
COPY --from=release /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=release --chown=10001:10001 /data/ /data/
COPY --from=release /lakecursor /usr/local/bin/lakecursor
USER 10001:10001
WORKDIR /data
ENV LAKECURSOR_HTTP=0.0.0.0:7878 LAKECURSOR_GRPC=0.0.0.0:50051
EXPOSE 7878 50051
ENTRYPOINT ["/usr/local/bin/lakecursor"]
