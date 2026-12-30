# Changelog

## 0.0.4

Lakecursor now tracks Delta Lake change data feeds on Spark 4.1. The listener uses Spark's source offsets to report the last fully processed commit version. You can keep the original DataFrame, query and checkpoint.

- Use `lakecursor-spark-delta-4.1_2.13-0.0.4.jar` from the SDK with Delta Lake 4.5.0, Spark 4.1.4 and Scala 2.13.17. Upgrade the server before attaching the reader. Delta Lake support is Spark-only.
- Compare the processed version with the observed log head in the revision graph and OpenTelemetry. Enable checkpoint reporting to track the durable position separately. Missing history leaves lag unknown.
- Run `mise run up` and `mise run smoke:delta-spark-4.1` from the checkout to test inserts, updates, deletes and a restart without the listener.

See the [Delta Lake setup guide](https://github.com/Transductive/lakecursor/blob/v0.0.4/apache-spark/delta-lake/v4.1.x/README.md) for a Java example and supported source options.

## 0.0.3

**Breaking change for Flink 1.20 users.** Keep the v0.0.2 SDK for jobs on Flink 1.20. For Flink 2.x, choose the JAR that matches both the engine line and the table format. The reader protocol stays at v1.

- Replace Flink 1.20 with Iceberg 1.11.0 readers for Flink 2.0.2 and 2.1.3 and Iceberg 1.12.0 readers for Flink 2.2.2 and 2.3.1. Hudi supports Flink 2.0.2 and 2.1.3. The default mixed and Table Topic pipelines use Flink 2.0.2.
- Organize Flink and Spark wrappers by engine, table format and shared release line. Pin the exact tested dependencies in each POM.
- Add Scala 2.13 reader JARs for Iceberg 1.12.0 on Spark 4.1.4 and Hudi 1.2.1 on Spark 4.1.1. Keep the existing Spark 3.5 JARs and listener APIs.
- Show the running Spark version in reader details and the revision graph when the listener reports it.
- Exercise real Iceberg merges, restart and reader positions with `mise run smoke:upsert` and a local open-lake-upsert checkout.
- Link AutoMQ Table Topic offset batches to their Iceberg snapshots in the revision graph. Inspect Kafka group offsets and table reader positions side by side.

## 0.0.2

Architecture, build reliability and optional Kafka consumer-group observation. The reader v1 protocol and existing Flink and Spark integration entry points remain compatible.

- Poll Kafka-compatible brokers for committed offsets, partition lag and group assignments. Add Kafka reader and topic views, offset OTEL metrics and an AutoMQ smoke on RustFS.
- Verify AutoMQ Table Topics with Confluent Schema Registry and an Iceberg REST catalog, using Kafka consumers alongside Flink and Spark readers of the materialized table. Provide source and pull-only smoke commands.
- Make persistent report insertion, capacity cleanup and recovery checkpoint updates transactional. Keep sequence numbers monotone after cleanup.
- Bound ingestion admission and protected in-memory reader detail. Preserve reader positions when report history is evicted.
- Separate projection, lineage, validation, storage policy and administration. Share Java delivery lifecycle and report envelopes across engines.
- Extract the graph layout from its UI controller and verify branch layout and rolling history behavior.
- Build release images from the tagged commit on native AMD64 and ARM64 runners, then distribute the tested images and SDK with release-versioned Compose references.

## 0.0.1

Lakecursor shows where Flink and Spark streaming readers are on Apache Iceberg and Apache Hudi tables. It compares each reader’s last processed position with the latest observed write. If the job checkpoints, Lakecursor also shows where it could resume.

### Try it with Docker Compose

In an empty directory, run the following commands to start five readers on one Iceberg table. Docker pulls the published images for Linux on AMD64 or ARM64.

```sh
curl -fsSLO https://raw.githubusercontent.com/Transductive/lakecursor/v0.0.1/compose.yaml
docker compose --profile smoke up
```

Open [Datasets](http://127.0.0.1:7878/?page=datasets), select the mixed table and click **Go live**. One Flink reader restores an earlier savepoint and catches up. The dashboard stays available after the jobs finish.

### What’s included

- Explore snapshot history, branches, tags and individual reader positions. Track processing lag in revisions, time, bytes, files and records when the table provides those measurements.
- Add a Java 17 reader library to a Flink or Spark job without changing its checkpoint format. Send reports over HTTP or HTTPS, or use the optional gRPC transport.
- Run in memory with Arrow and DataFusion, or store metadata in PostgreSQL or SQLite. The defaults are seven days and 50 MB. If history rolls off, Lakecursor retains the reader position and marks unavailable lag as unknown.
- Export OpenTelemetry metrics and configure Basic Auth or a proxy.

Hudi readers use completion-time boundaries and require table version 8 or newer and a V2 streaming source. Hudi byte and record lag are unavailable.

### Downloads

- `lakecursor-linux-amd64.tar.gz` contains the server image. Run `docker load -i lakecursor-linux-amd64.tar.gz`, then `docker run --rm -p 127.0.0.1:7879:7878 lakecursor:v0.0.1 --demo` to open the [simulator](http://127.0.0.1:7879/).
- `lakecursor-sdk-v1.tar.gz` contains the four reader JARs, Javadocs, optional gRPC transport, protocol schema and examples.
- `lakecursor-site.zip` contains the offline field guide and API documentation.
- `SHA256SUMS` lists the digest of each archive.

See the [field guide](https://transductive.github.io/lakecursor/) and [API Reference](https://transductive.github.io/lakecursor/docs/api/) for setup and tested connector versions.
