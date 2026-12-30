# Reporting positions

## Send a report

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix.

For gRPC, add `lakecursor-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With the optional JAR, HTTP(S) starts with JSON and uses binary Protobuf for later reports when the server advertises `application/protobuf` in `Accept-Post`. The URL and TLS settings stay the same. An HTTP 415 response switches the sender back to JSON for that registration.

## One event model

POST one JSON object (`application/json`) or one serialized [Protobuf Event](../proto/lakecursor.proto) (`application/protobuf`) to `/api/v1/events`. Send the raw message without gRPC framing. Both return a JSON receipt with `event_id` and `duplicate`. The optional gRPC method `lakecursor.v1.Ingestion/Report` returns a Protobuf receipt.

All three paths use the same generated Rust `Event` and the same validation, deduplication and projection code. The JSON field `type` maps to `kind`. A `consumer.processed` event advances the processing pointer. A `consumer.checkpoint` event records a separate durable position. Lakecursor computes lag from the retained ancestry and returns unknown when the necessary links are missing.

Set `LAKECURSOR_MAX_REPORT_BYTES` or `--max-report-bytes` on the server to limit each gRPC message or HTTP request body. The default is 1 MiB (1,048,576 bytes). This is independent of the retained storage budget. When Lakecursor rejects a large worker list with gRPC OUT_OF_RANGE or HTTP 413, Flink retries with the same event ID, reader position and split totals, omitting individual workers. If you set the same byte limit on the JobManager, Flink can send the summary directly. More than 1,024 workers always use aggregate counts.

Every report needs a globally unique `event_id`, a `dataset` qualified across catalogs, and an event type. The `reference` defaults to `main`. The optional `format` is a consistent string per dataset. IDs are opaque, trimmed strings up to 256 bytes. Send Iceberg snapshot IDs, Delta Lake versions and Hudi completion instants as strings to preserve precision.

For Delta Lake, use `format: "Delta Lake"` and `revision_type: "version"`. Send canonical decimal strings for versions including `"0"`. Link version N to N−1 and mark 0 as the root. A Spark completion carries the fully processed version in both `revision` and `spark_batch.revision`. Omit file offsets. A checkpoint report is optional.

For a Hudi table, use `format: "Hudi"`, `revision_type: "instant"` on observations and a 17-digit completion time as the revision. Link adjacent completed write boundaries through `parent`. Omit the parent when the preceding boundary is unknown. Include `committed_at_ms` only when the UTC time is known. A Spark Hudi completion can include `spark_batch` with the matching revision, batch ID and measured batch counters. Omit Iceberg file offsets.

| Type | Required additional fields | Effect |
| --- | --- | --- |
| `revision.observed` | `revision` | Record lineage and optionally set `observed_head: true` to advance the reference |
| `revision.expired` | `revision` | Mark a confirmed snapshot expiration without moving any pointer |
| `reference.updated` | `revision` | Move a reference, including an intentional rollback |
| `consumer.processed` | `consumer`, `revision` | Advance the last fully processed revision, the primary lag position |
| `consumer.checkpoint` | `consumer`, `revision` | Record the position covered by a completed checkpoint, when available |
| `consumer.progress` | `consumer`, `current` | Report processing and optional `next` without advancing either completed position |

Readers can include their `consumer` on metadata reports. Metadata alone creates no reader position. Set `timestamp_ms` to the discovery time and `committed_at_ms` to the revision's commit time when known. For backfill, omit `observed_head`. Only send `revision.expired` when the source confirms expiration. Disappearance from a limited history window is insufficient.


- Include optional `instance` and `engine` on consumer reports. Keep the instance stable across its reports. Omit the instance to represent a group-level position.
- Revision reports take an optional `parent` or `root: true` for a confirmed origin. Omit both for incomplete lineage. Optional `records`, `bytes`, and `files` are nonnegative incremental counts for that revision.
- Use `timestamp_ms` for the actual event time in Unix milliseconds. The server defaults to arrival time and rejects clocks more than 30 seconds ahead. Later timestamps win for each position, with arrival order breaking ties. A processing completion clears older in-flight progress. Subsequent checkpoint acknowledgements update the recovery position independently.
- On a processing completion, optionally include `processed_bytes`, `processed_records`, and `duration_ms` for that completed interval. These are deltas. Send them once per interval. Checkpoint-only readers can include them on checkpoints until they start reporting processing completions. Replayed work counts toward measured totals. Last throughput divides measured bytes by that interval's duration.
- While the ID is retained, retry the same payload with the same event ID. Success returns the ID and a `duplicate` boolean. Reusing an ID with different data, contradictory lineage, and cycles return HTTP 409. Invalid fields return 400 or 422.
- `GET /api/v1/overview?range=60` returns current positions, lag, status, and activity buckets. Supported ranges in minutes are 15, 60, 360, and 1440. The range affects the chart only. `GET /api/v1/events` returns the latest 100 accepted reports in reverse arrival order. `GET /healthz` checks the writer task.

## Parallel sources

The Flink client includes the optional `run_started_ms` on each report. It is the coordinator start time in Unix milliseconds. A newer run for the same consumer, instance, dataset and reference clears the previous run's live positions, worker details, replay marker and measured work. Historical reports and table ancestry follow normal retention. Delayed reports from earlier runs cannot move the current reader. Use synchronized clocks and one active coordinator per reader identity. Update Lakecursor before deploying clients that send this field.

Keep `dataset`, `reference` and `consumer` stable for the logical source. The Flink wrapper sends one source-level position and omits the instance. An optional `split_progress` on `consumer.progress` or `consumer.processed` gives the revision, total splits, number finished and a list of workers. A worker reports its subtask index, currently assigned split number and revision, last finished split number and revision, and completion count since the coordinator started. A zero split number indicates no assignment. A new summary replaces the previous worker list. Completed checkpoints leave the worker view unchanged.

Split numbers are display labels local to a plan. Neither the subtask index nor the split number is a durable reader identity. The source can be reading multiple snapshots concurrently. The source-level pointer advances only through consecutive finished plans. Lag, retention and telemetry use this single reader position.

## Kafka broker samples

The optional server-side collector uses the same storage event log. It emits
`kafka.topic` for topic boundaries and `kafka.group` for a consumer group's
partition offsets, with `format` and `engine` set to `Kafka`. The dataset is
`kafka:<topic>`, the reference is the cluster alias, and the group ID is the
consumer on group samples. `kafka_offsets` contains separate partition
positions and optional member/client identities. A missing offset is unknown.
These events carry no table revisions or checkpoint positions. See
[Kafka consumer groups](kafka.md) for deployment configuration.

For AutoMQ Table Topics, the server's optional collector attaches `table_materialization` to `revision.observed` on the Iceberg main branch. It contains the source topic and cluster identity, AutoMQ commit UUID, optional watermark and corroborated per-partition start and exclusive end offsets. An empty vector indicates unavailable offset evidence. `GET /api/v1/table-topics` returns the linked snapshot batches and reader positions, with optional `table`, `cluster`, `topic` and `limit` query parameters.
