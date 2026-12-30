# Lakecursor Reader SDK v1

Implement one metadata channel per reader. A reader reports its discoveries and progress. It never needs to send a heartbeat, a row, a file path, a query plan or a credential inside an event.

## Wire contract

Use one transport per attempt. The [schema](lakecursor.proto) defines field numbers and types. The [conformance vectors](reader-v1.jsonl) contain one HTTP request body per line. POST each line separately, in file order, to an empty test instance.

| Transport | Request | Success |
| --- | --- | --- |
| HTTP | POST `<base>/api/v1/events`, UTF-8 JSON object, `Content-Type: application/json` | 200 with `{"event_id":"...","duplicate":false}` |
| HTTP | POST `<base>/api/v1/events`, binary Event, `Content-Type: application/protobuf` | 200 with the same JSON receipt |
| gRPC | Unary `/lakecursor.v1.Ingestion/Report` with binary Event | OK with Receipt |

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix.

For gRPC, add `lakecursor-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With the optional JAR, HTTP(S) starts with JSON and uses binary Protobuf for later reports when the server advertises `application/protobuf` in `Accept-Post`. The URL and TLS settings stay the same. An HTTP 415 response switches the sender back to JSON for that registration.

The server accepts up to 1 MiB (1,048,576 bytes) per encoded Protobuf message or JSON body by default. Set `LAKECURSOR_MAX_REPORT_BYTES` or `--max-report-bytes` to change it. An oversized report gets gRPC OUT_OF_RANGE or HTTP 413. Flink retries without worker details and keeps the split counts and pointer. Set the same environment variable on the Java reader to skip the oversized upload and send the summary directly. The storage budget is independent.

HTTP JSON uses snake_case fields, JSON numbers for counts and times, and `type` for the Protobuf `kind` field. Use strings for every revision ID, including Iceberg snapshot IDs, Hudi completion instants and Delta Lake commit versions. Omit unknown optional values. Zero is a measurement. Omitted strings and flags default to empty and false. Unknown top-level JSON fields are rejected. Upgrade servers before using added fields.

With Basic Auth, send `Authorization: Basic <base64(UTF-8(user + ":" + password))>` on HTTPS or lowercase `authorization` metadata on TLS gRPC. Never follow redirects with report credentials. Preserve any path prefix in the HTTP base. gRPC uses its fixed service path.

## Identity and ordering

- Supply a globally unique `event_id`, `dataset` and `type` on every event. Use one stable catalog-qualified dataset across engines. Keep `format` consistent. Identifiers must be trimmed, free of control characters and at most 256 UTF-8 bytes.
- Reader identity is the tuple of dataset, reference (default `main`), consumer and optional stable instance. Use one consumer for one logical stream. Two independent replicas need different instances. Use distinct names for independent Spark and Flink readers. Worker IDs and run IDs do not belong in the instance.
- Set `timestamp_ms` to the event time in positive Unix milliseconds or omit for receipt time. Keep clocks within 30 seconds ahead of the server. For each execution, use the same `run_started_ms` on observations with a consumer and all progress, processing and checkpoint reports. It must be positive and no later than the event. A later start resets the reader, even after restoring an old savepoint. Older runs cannot advance its position. Within a run, report in order. Later times win for each pointer and arrival breaks ties.
- Use a bounded asynchronous channel. A monitoring outage should never block reading or change source state. Acknowledge success only after the server receipt. Retry transport failures with the identical body and ID. Retained duplicates return success with `duplicate=true`. Deduplication ends when the original report expires, is cleared or is evicted. Memory mode loses all state on restart.

## Event types

| HTTP type | Required besides the envelope | Meaning |
| --- | --- | --- |
| revision.observed | revision | Discover one revision. Set observed_head to true only on the actual reference head. |
| reference.updated | revision | Set a reference explicitly, including rollbacks. Set reference_type to branch or tag. |
| revision.expired | revision | Confirm expiration from authoritative metadata. A missing item in a bounded history window is insufficient. |
| consumer.progress | consumer, current | Show in-flight work. Optionally supply next. Omit revision. |
| consumer.processed | consumer, revision | Report the last fully completed revision, even when a later revision is in flight. |
| consumer.checkpoint | consumer, revision | Report a completed durable checkpoint only when available. |

For observations include `parent` when known, `root:true` for a confirmed origin or neither when uncertain. Use `committed_at_ms` for the actual commit time. Optional `revision_type` describes the node. Optional `records`, `bytes` and `files` are nonnegative additions. Operation is append, replace, overwrite or delete. A replace counts as a revision with zero logical additions. A delete or overwrite makes outstanding data counts unknown. Unknown ancestry cannot establish a distance. Explicit expiration preserves observed lineage and warns affected checkpoint readers.

Processing lag uses the last completed position. A checkpoint-only client can supply that position until the first explicit completion. Optional `processed_bytes`, `processed_records` and `duration_ms` are nonnegative interval deltas. Report them once per interval. A checkpoint can carry them for a checkpoint-only reader. Do not generate synthetic checkpoints. If a batch finishes A and begins B, send completion for A followed by progress for B.

## Engine extensions

Set `engine` consistently. Attach at most one extension to progress or processing events. Its revision must match current or revision respectively. Omit unavailable extensions entirely.

- **Spark** uses `spark_batch` with engine `Spark`. Send batch_id and revision. Optional `spark_batch.engine_version` is the running Spark version from `SparkSession.version()`. Omit it when unavailable. The value must be trimmed, nonempty and at most 128 bytes without control characters. For Delta Lake, specify format `Delta Lake` and the complete decimal commit version on consumer.processed. Omit file_position and added_files. For Hudi, specify format `Hudi` on consumer.processed and use the completed write instant. Omit file_position and added_files. For Iceberg, send file_position as an exclusive file offset. For partial work it is less than added_files when known. On completion both values must be equal and positive. Optional input_rows, duration_ms, input_rows_per_second and processed_rows_per_second describe the entire micro-batch. All numbers must be nonnegative and finite.
- **Flink** uses `split_progress` with revision, total, finished and workers. Finished is less than total on progress and equal on completion. Use up to 1,024 unique zero-based subtask IDs. Each worker supplies subtask, current, split, last_finished, last_split and completed. Split numbers start at one within each plan. Use zero and an empty revision for an absent assignment or completion. Completed counts work in this execution. Never persist monitoring identifiers in engine checkpoints.

## Failures and compatibility

| HTTP | gRPC | Handling |
| --- | --- | --- |
| 400, 415, 422 | INVALID_ARGUMENT | Correct the request and content type |
| 401 | UNAUTHENTICATED | Correct deployment credentials |
| 409 | ALREADY_EXISTS | Resolve conflicting IDs or metadata |
| 413 | OUT_OF_RANGE | Reduce the encoded report size |
| 507 | RESOURCE_EXHAUSTED | Review the storage budget |
| 503 | UNAVAILABLE | Back off and retry within a bounded retry window |

Readers should tolerate unknown response fields. Existing field numbers and meanings stay stable in v1. New features use additive optional fields. Breaking changes require a new package and HTTP version.

In the conformance example, after line four the rollup has 512 bytes of processing lag and no checkpoint. At the end its processing lag is zero, its checkpoint is expired with 512 bytes of known historical lag, and audit has one active Flink split. Retrying each vector immediately through either transport must produce a duplicate receipt.
