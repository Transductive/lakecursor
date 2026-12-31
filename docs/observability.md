# OpenTelemetry

## Consumer lag in Grafana

Three Flink jobs and two Spark queries read the same 28 Iceberg snapshots in this [local smoke test](testing.md). Each line tracks one reader’s distance from the latest observed snapshot on `main`.

[![Grafana shows five readers catching up. Flink audit peaks at 23 snapshots behind and Spark audit at 18.](../site/static/grafana/snapshot-lag.png)](../site/static/grafana/snapshot-lag.png)

**All five readers finished at zero.** While the table was growing, `spark-fast` fell at most three snapshots behind. After the last append, `flink-audit` still had 23 snapshots to process and took nearly three minutes to catch up.

[Get the Grafana dashboard JSON](../site/static/grafana/lakecursor-lag.json) or [connect the collector](#connect-the-collector). Select any chart to open it at full size.

### How much data is left?

This closer look at the first part of the run shows logical bytes remaining. At the peak, those 23 snapshots represented **52.3 kB** for `flink-audit`. By the end of this window, the other four readers had caught up.

[![Grafana shows Flink audit with 34.1 kB left after the four other readers reach zero.](../site/static/grafana/byte-lag.png)](../site/static/grafana/byte-lag.png)

Compare `lakecursor.reader.lag.bytes` with `lakecursor.reader.lag.snapshots` during compaction. Rewrites can add snapshots without adding logical data. Grafana scales the byte axis to kB, MB or GB as the backlog grows.

### What would a restart replay?

Choose a **Checkpoint reader** to compare its processed position with its last confirmed checkpoint. At the peak, `flink-restore` had 17 snapshots left to process. Its checkpoint was 18 snapshots behind, so restoring that checkpoint would revisit one snapshot of completed work.

[![Grafana compares processing and checkpoint lag for flink-restore. Both fall to zero.](../site/static/grafana/checkpoint-lag.png)](../site/static/grafana/checkpoint-lag.png)

A reader that never reports a checkpoint still appears in the processing panels. Lakecursor omits its checkpoint series.

### Kafka consumer groups

In a separate run of the [AutoMQ scenario](kafka.md), two groups read a topic with two partitions. For this capture, we split the remaining work for `audit` into three batches of 60. Its lag dropped from **180 offsets to zero** while `analytics` stayed 100 offsets behind.

[![Grafana shows audit lag falling from 180 to 120 to 60 to zero while analytics stays at 100 offsets.](../site/static/grafana/kafka-lag.png)](../site/static/grafana/kafka-lag.png)

Select a **Kafka cluster** and **Topic** to compare groups. The panel uses `lakecursor.reader.kafka.lag.offsets`, which already sums lag across partitions. To find a partition holding a group back, query `lakecursor_reader_kafka_partition_lag_offsets` in Prometheus and split by `partition`.

## Connect the collector

Lakecursor sends metrics over OTLP/gRPC when you set an endpoint. For the [Compose smoke test](testing.md), add these settings to `.env` alongside `compose.yaml` and recreate the service. Replace `collector` with a host the Lakecursor container can reach.

```sh
OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://collector:4317
OTEL_METRIC_EXPORT_INTERVAL=1000
LAKECURSOR_OTEL_CHECKPOINT_LAG=true
LAKECURSOR_MIXED_SNAPSHOTS=28
```

The one-second interval makes short runs visible. The default is 60,000 milliseconds and the minimum is 1,000. HTTPS uses bundled WebPKI roots.

The screenshots use an OpenTelemetry Collector with the Prometheus exporter. Run it on a private network with this configuration.

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
exporters:
  prometheus:
    endpoint: 0.0.0.0:8889
    translation_strategy: UnderscoreEscapingWithoutSuffixes
    metric_expiration: 3s
service:
  pipelines:
    metrics:
      receivers: [otlp]
      exporters: [prometheus]
```

1. Configure Prometheus to scrape `collector:8889` every second for this run. Set `honor_labels: true` on the scrape job to keep the reader’s `instance` label. For slower exports, increase `metric_expiration` to cover several export intervals.
2. In Grafana, set the Prometheus data source’s scrape interval to match. Import the [dashboard JSON](../site/static/grafana/lakecursor-lag.json) and select that data source.
3. Run `docker compose --profile smoke up`. Select the new `smoke.mixed_*` dataset and the `main` branch. The Kafka panel needs [broker polling](kafka.md) and consumer group commits.

The collector translates dots to underscores without adding unit suffixes. For example, the first panel uses this PromQL query with Grafana’s dataset and branch filters.

```text
lakecursor_reader_lag_snapshots{dataset=~"$dataset", branch=~"$branch"}
```

## Metric reference

For Delta Lake, `lakecursor.reader.lag.versions` counts transaction log versions between the last complete source position and the observed head. `lakecursor.reader.checkpoint.lag.versions` uses the optional durable position. A gap in the retained links leaves the distance unknown. Commit versions can include changes that produce no CDF rows. Use the Spark micro-batch measurements for row counts and processing rates.

For Hudi the corresponding series are `lag.instants`, `checkpoint.lag.instants` and `instant.duration`. The distance counts completed write boundaries along known links. Spark reports the batch metrics it can measure and omits file position and file count. The reader may be several instants behind with no byte estimate.

The Rust service emits `lakecursor.reader.*` metrics with dataset, branch, consumer and optional stable instance attributes. Revision IDs stay out of the metric labels. Missing measurements are omitted. Readers without a reported checkpoint emit no checkpoint series. Set `LAKECURSOR_OTEL_CHECKPOINT_LAG=false` to suppress checkpoint lag gauges globally. This defaults to true and leaves checkpoint age and expiration reporting independent. Collector failures are logged independently of ingestion.

| Suffix | Meaning |
| --- | --- |
| `lag.snapshots`, `lag.instants`, `lag.versions` | Distance to the head in Iceberg snapshots, Hudi write instants or Delta Lake versions, respectively |
| `lag.bytes`, `lag.records`, `lag.seconds` | Processing lag in logical data and commit time when measured |
| `checkpoint.lag.snapshots`, `checkpoint.lag.instants`, `checkpoint.lag.versions` | Distance from the last confirmed checkpoint to the head in the table's unit |
| `checkpoint.lag.bytes`, `checkpoint.lag.records`, `checkpoint.lag.seconds` | Optional checkpoint lag in logical data and commit time |
| `processed.bytes`, `processed.records` | Monotonic cumulative sums of reported work |
| `processed.rate` | Last measured throughput in bytes/s |
| `snapshot.duration`, `instant.duration`, `version.duration` | Duration in seconds when the reader reports a completed interval |
| `advance.rate`, `incoming.rate`, `catch_up.duration` | Logical bytes/s advanced and added, estimated seconds to head |
| `processed.age`, `checkpoint.age`, `head.age` | Seconds since processing completion, checkpoint report and head observation |
| `replaying`, `checkpoint.expiration_confirmed` | 1 when observed, otherwise 0. An unconfirmed expiration does not prove availability. |
| `spark.batch.input.rows`, `spark.batch.duration` | Reported micro-batch input rows and duration in seconds |
| `spark.batch.input.rate`, `spark.batch.processed.rate` | Spark input and processing rates in rows per second |
| `spark.batch.file.position`, `spark.batch.files` | Exclusive file offset and added file count of the ending snapshot |

## Kafka offset metrics

When broker polling is enabled, Kafka readers emit gauges with `dataset`, `cluster`, `topic`, and `consumer` attributes. Partition gauges also include `partition`. These use the same `lakecursor.reader.` prefix.

| Suffix | Meaning |
| --- | --- |
| `kafka.lag.offsets` | Sum of known end-minus-committed offsets across the group's observed partitions, omitted when incomplete or stale |
| `kafka.sample.age` | Seconds since the last broker sample |
| `kafka.commit.rate`, `kafka.catch_up.duration` | Offsets advanced per second and estimated seconds to catch up |
| `kafka.partition.lag.offsets` | Partition offset lag |
| `kafka.partition.committed.offset`, `kafka.partition.end.offset`, `kafka.partition.earliest.offset` | Partition boundaries |
| `kafka.partition.retention_gap.offsets` | Committed position behind the earliest retained offset |

Kafka group observations do not emit table revision, byte lag or checkpoint series. See [Kafka consumer groups](kafka.md).

## Interpret gaps

Suppose a reader has caught up and its last checkpoint covers a snapshot two appends behind. The processing series reports zero. The checkpoint series can still report two revisions. For a reader without checkpointing the checkpoint series is absent.

When Lakecursor evicts part of a reader’s ancestry, it retains the last pointer but loses evidence for the distance. Preserve gaps in charts. Filling them with zero would show a reader as caught up without evidence.
