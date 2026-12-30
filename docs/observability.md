# OpenTelemetry

For Iceberg, start with `lakecursor.reader.lag.bytes` and `lakecursor.reader.lag.snapshots`, grouped by dataset, branch, consumer and instance. Compare the two when the table is being compacted. A reader can cross several rewritten snapshots without processing additional logical bytes.

## Connect the collector

```sh
OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://collector:4317
OTEL_METRIC_EXPORT_INTERVAL=15000
LAKECURSOR_OTEL_CHECKPOINT_LAG=true
```

Put these settings in the Compose `.env` file and recreate the service. Substitute a collector address reachable from the Lakecursor container.

Set `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` to an OTLP/gRPC collector address such as `http://collector:4317` reachable from the service. HTTPS uses bundled WebPKI roots. Set `OTEL_METRIC_EXPORT_INTERVAL` in milliseconds (default 60000, minimum 1000). Export stays disabled without an endpoint. The Compose demo does not inherit these settings.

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
