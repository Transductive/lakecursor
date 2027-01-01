# Lakecursor

Lakecursor explores how to measure reader progress as data moves between
message brokers and open table formats. When several jobs consume the same
data, operators need to know how much each job has processed and where it
can resume after a restart.

Lakecursor shows Kafka consumer groups alongside Flink and Spark readers.
It tracks each reader in the units its source uses, such as partition
offsets or table snapshots. For readers that report checkpoints, it shows
processing lag and checkpoint lag separately.

## Readers

| Source | Flink | Spark | Position |
| --- | --- | --- | --- |
| Apache Iceberg | [2.0](apache-flink/apache-iceberg/v2.0.x/README.md), [2.1](apache-flink/apache-iceberg/v2.1.x/README.md), [2.2](apache-flink/apache-iceberg/v2.2.x/README.md), [2.3](apache-flink/apache-iceberg/v2.3.x/README.md) | [3.5](apache-spark/apache-iceberg/v3.5.x/README.md), [4.1](apache-spark/apache-iceberg/v4.1.x/README.md) | Snapshot |
| Apache Hudi | [2.0](apache-flink/apache-hudi/v2.0.x/README.md), [2.1](apache-flink/apache-hudi/v2.1.x/README.md) | [3.5](apache-spark/apache-hudi/v3.5.x/README.md), [4.1](apache-spark/apache-hudi/v4.1.x/README.md) | Completed write instant |
| Delta Lake | — | [4.1](apache-spark/delta-lake/v4.1.x/README.md) | Change feed commit version |

For [Kafka and AutoMQ](docs/kafka.md), Lakecursor polls the broker for committed offsets and lag by partition. Consumer groups need no SDK.

For an [AutoMQ Table Topic](docs/kafka.md#table-topic-smoke), the graph connects
Kafka offsets to the Iceberg snapshots that contain those records.

## Reading Lag

Suppose a reader checkpoints, processes a 12 MB append and crosses a compaction.
Another 8 MB arrives. The reader has **8 MB of processing lag**. Its **checkpoint lag
is 20 MB** because a restart would replay the first append too. The compaction adds no new data.

If the reader reports no checkpoint, only processing lag appears. If the history
needed to measure a distance is missing, Lakecursor shows the position with
unknown lag. [Reading the revision graph](docs/readers.md) walks through each snapshot.

## Field Guide

1. [Observe a reader](docs/getting-started.md). Compare five jobs on one Iceberg
   table, or use the simulator (`ghcr.io/transductive/lakecursor:v0.0.4 --demo`)
   for synthetic reports.
2. [Connect an application](docs/getting-started.md#connect-a-reader). Choose a
   [compatible JAR](site/content/docs/development.md#reader-compatibility)
   or implement the [reporting protocol](docs/protocol.md).
3. [Deploy the service](deploy/README.md). Configure access, choose
   [storage and retention](docs/storage.md) and [export metrics](docs/observability.md).

The [published guide](https://transductive.github.io/lakecursor/docs/) and [API reference](https://transductive.github.io/lakecursor/docs/api/) accompany the [released SDK](https://github.com/Transductive/lakecursor/releases/latest).

[Transductive OSS](https://transductive.github.io/) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE) · [Notices](NOTICE)
