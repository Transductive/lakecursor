# Lakecursor

**Where are your streaming readers across Kafka and open table formats?**

Lakecursor is a reader observability tool by **[Transductive OSS](https://transductive.github.io/)**. It shows what each reader has processed, how far it is behind and where it could resume.

Follow Kafka consumer groups alongside Flink and Spark readers. When AutoMQ writes a Table Topic to Iceberg, you can trace the offsets and the resulting snapshots on the same graph.

[Interactive example](https://transductive.github.io/lakecursor/) · [Field guide](https://transductive.github.io/lakecursor/docs/) · [API Reference](https://transductive.github.io/lakecursor/docs/api/) · [Latest release](https://github.com/Transductive/lakecursor/releases/latest)

## Readers

| Source | Flink | Spark | Position |
| --- | --- | --- | --- |
| Apache Iceberg | [2.0](apache-flink/apache-iceberg/v2.0.x/README.md), [2.1](apache-flink/apache-iceberg/v2.1.x/README.md), [2.2](apache-flink/apache-iceberg/v2.2.x/README.md), [2.3](apache-flink/apache-iceberg/v2.3.x/README.md) | [3.5](apache-spark/apache-iceberg/v3.5.x/README.md), [4.1](apache-spark/apache-iceberg/v4.1.x/README.md) | Snapshot |
| Apache Hudi | [2.0](apache-flink/apache-hudi/v2.0.x/README.md), [2.1](apache-flink/apache-hudi/v2.1.x/README.md) | [3.5](apache-spark/apache-hudi/v3.5.x/README.md), [4.1](apache-spark/apache-hudi/v4.1.x/README.md) | Completed write instant |
| Delta Lake | — | [4.1](apache-spark/delta-lake/v4.1.x/README.md) | Change feed commit version |

For [Kafka and AutoMQ](docs/kafka.md), Lakecursor polls the broker for committed offsets and lag by partition. Consumer groups need no SDK.

## Run locally

Run these commands in an empty directory with Docker Compose. The public images support Linux on AMD64 and ARM64.

```sh
curl -fsSLO https://raw.githubusercontent.com/Transductive/lakecursor/main/compose.yaml
docker compose --profile smoke up
```

Open [Datasets](http://127.0.0.1:7878/?page=datasets), select `smoke.mixed_*` and choose **Go live**. Three Flink jobs and two Spark queries read one Iceberg table. Watch one job restore an earlier savepoint and catch up. Press Ctrl+C and run `docker compose --profile smoke down` to remove the stack.

For a [single-container simulator](http://127.0.0.1:7879/?page=datasets) with synthetic reports, run

```sh
docker run --rm -p 127.0.0.1:7879:7878 ghcr.io/transductive/lakecursor:v0.0.4 --demo
```

## Connect a reader

Start the service with `docker compose up -d lakecursor`. Download the [Java 17 reader SDK](https://github.com/Transductive/lakecursor/releases/latest/download/lakecursor-sdk-v1.tar.gz) and [match the JAR](site/content/docs/development.md#reader-compatibility) to your table format, engine and Scala binary version. Your job supplies the connector.

For a Flink Iceberg source, wrap it before calling `env.fromSource` and keep its existing UID.

```java
var source = LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-audit");
```

For a Spark Delta Lake change feed, wrap the configured reader and use the same query name on the writer.

```java
var reader = spark.readStream().format("delta").option("readChangeFeed", "true");
var orders = LakecursorDeltaSpark.watch(reader, "lakecursor", "orders-rollup").load(path);
```

Here `lakecursor` resolves to `http://lakecursor:7878/` on the Compose network. Use `http://127.0.0.1:7878/` from the host. The adapters leave native checkpoints intact. Reporting uses HTTP(S) by default, with optional [Protobuf and gRPC](proto/SDK-v1.md).

## Interpret lag

A reader finishes a 12 MB append, then crosses a compaction. An 8 MB append remains. Its **processing lag** stays at 8 MB through the rewrite. If its checkpoint predates both appends, its **checkpoint lag** is 20 MB.

Without a reported checkpoint, only processing lag appears. When history is missing, Lakecursor keeps the position and marks the distance unknown. [Read the revision graph](docs/readers.md) or [export OpenTelemetry metrics](docs/observability.md).

## Deploy and develop

The Rust service runs in memory with Arrow and DataFusion by default. Use PostgreSQL or SQLite for persistence. Keep an open deployment on loopback and configure authentication and TLS before allowing remote access.

- [Deployment, Basic Auth and proxies](deploy/README.md) · [Storage and retention](docs/storage.md)
- [Build from source](site/content/docs/development.md) · [Smoke tests and benchmarks](docs/testing.md) · [Build the field guide](site/README.md)
- [Custom readers](docs/protocol.md) · [AutoMQ Table Topics](docs/kafka.md#table-topic-smoke)

[Transductive](https://github.com/Transductive) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE) · [Third-party notices](NOTICE)
