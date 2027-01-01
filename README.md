# Lakecursor

Lakecursor explores the design of thin interfaces for streaming positional
awareness across data lakes and lakehouses. One example is the
[*streaming cursor*](docs/streaming-cursors.md).

## Streaming Cursors

A streaming cursor is a named projection of a reader's progress through the
history of a data source. A single pipeline can report several cursors over
its lifetime.

An Iceberg reader's **processing cursor** can reach the latest snapshot while
its **checkpoint cursor** still points to an earlier one. Before expiring
snapshots after compaction, operators can use both cursors to identify the
history the reader may still need for recovery.

## Readers

| Source | Flink | Spark | Position |
| --- | --- | --- | --- |
| Apache Iceberg | [2.0](apache-flink/apache-iceberg/v2.0.x/README.md), [2.1](apache-flink/apache-iceberg/v2.1.x/README.md), [2.2](apache-flink/apache-iceberg/v2.2.x/README.md), [2.3](apache-flink/apache-iceberg/v2.3.x/README.md) | [3.5](apache-spark/apache-iceberg/v3.5.x/README.md), [4.1](apache-spark/apache-iceberg/v4.1.x/README.md) | Snapshot |
| Apache Hudi | [2.0](apache-flink/apache-hudi/v2.0.x/README.md), [2.1](apache-flink/apache-hudi/v2.1.x/README.md) | [3.5](apache-spark/apache-hudi/v3.5.x/README.md), [4.1](apache-spark/apache-hudi/v4.1.x/README.md) | Completed write instant |
| Delta Lake | — | [4.1](apache-spark/delta-lake/v4.1.x/README.md) | Change feed commit version |

For [Kafka and AutoMQ](docs/kafka.md), Lakecursor polls the broker for committed offsets and lag by partition. Consumer groups need no SDK.

For an [AutoMQ Table Topic](docs/kafka.md#table-topic-smoke), the graph connects
Kafka offsets to the Iceberg snapshots that contain those records.

## Field Guide

1. [Observe a reader](docs/getting-started.md). Compare five jobs on one Iceberg
   table, or use the simulator (`ghcr.io/transductive/lakecursor:v0.0.4 --demo`)
   for synthetic reports.
2. [Follow a reader through compaction](docs/streaming-cursors.md#compaction-with-a-backlogged-reader). Use the
   [revision graph](docs/readers.md) to compare processing lag and checkpoint lag.
3. [Connect an application](docs/getting-started.md#connect-a-reader). Choose a
   [compatible JAR](site/content/docs/development.md#reader-compatibility)
   or implement the [reporting protocol](docs/protocol.md).
4. [Deploy the service](deploy/README.md). Configure access, choose
   [storage and retention](docs/storage.md) and [export metrics](docs/observability.md).

The [published guide](https://transductive.github.io/lakecursor/docs/) and [API reference](https://transductive.github.io/lakecursor/docs/api/) accompany the [released SDK](https://github.com/Transductive/lakecursor/releases/latest).

[Transductive OSS](https://transductive.github.io/) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE) · [Notices](NOTICE)
