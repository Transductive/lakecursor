# Lakewatch

Lakewatch shows where streaming consumers are relative to the latest reported head of each dataset reference. Readers report the snapshots they discover and finish processing. They can also report in-flight work and completed checkpoints. No producer integration or heartbeats are required. Lakewatch never opens table data or needs catalog credentials.

The Rust binary serves the dashboard, embedded CSS and JavaScript, HTTP JSON API, and gRPC API. Axum and Tonic feed the same single-writer report log. Askama renders the dashboard and SVG charts on the server. The browser refreshes the view every ten seconds while live.

See the [deployment guide](deploy/README.md) for Basic Auth, secret files, reverse proxies and Java forward proxies. The [Reader SDK v1](proto/SDK-v1.md) includes example requests and retry semantics. Run `docker compose run --rm sdk` to package both Java clients into `dist/lakewatch-sdk-v1.tar.gz`.

## Run locally

From the repository root with Docker Desktop running, start Lakewatch and an optional simulator.

```sh
docker compose --profile demo up -d --build
```

| Service | Dashboard and HTTP | gRPC | Storage |
| --- | --- | --- | --- |
| Lakewatch | [127.0.0.1:7878](http://127.0.0.1:7878/) | 127.0.0.1:50051 | Arrow + DataFusion by default |
| Demo | [127.0.0.1:7879](http://127.0.0.1:7879/) | 127.0.0.1:50052 | Isolated Arrow + DataFusion |

Use `docker compose up -d --build` to start only Lakewatch. Stop both with `docker compose --profile demo down`.

**The new default is volatile.** With `LAKEWATCH_DATABASE_URL=memory`, reports, reader positions, totals and retry IDs reset when the process exits. Set a PostgreSQL URL for durability. Switching backends leaves existing databases untouched and starts a separate history.

**Upgrading an existing SQLite installation?** Set `LAKEWATCH_DATABASE_URL=sqlite:///data/lakewatch.db?mode=rwc` before starting Compose to keep using the previous `lakewatch-data` volume. For the previous native file, use `sqlite://lakewatch.db?mode=rwc`. Compose still mounts the volume for compatibility.

For native development use a current Rust toolchain and C linker. Windows MSVC needs the Visual Studio C++ build tools and Windows SDK. Cargo supplies the protobuf compiler.

```sh
cargo run --locked
# Or run the simulator on the same default ports, ignoring the database URL
cargo run --locked -- --demo
```

| Option | Environment | Native default |
| --- | --- | --- |
| `--http` | `LAKEWATCH_HTTP` | `127.0.0.1:7878` |
| `--grpc` | `LAKEWATCH_GRPC` | `127.0.0.1:50051` |
| `--database-url` | `LAKEWATCH_DATABASE_URL` | `memory` |
| `--storage-budget-mb` | `LAKEWATCH_STORAGE_BUDGET_MB` | `50` |
| `--retention-days` | `LAKEWATCH_RETENTION_DAYS` | `7` |
| `--eviction-policy` | `LAKEWATCH_EVICTION_POLICY` | `OLDEST_FIRST` |

Compose reads `.env` from the project directory. Copy [the example](.env.example) if you need a starting point. The native executable accepts environment variables and command-line flags directly.

For PostgreSQL, set `LAKEWATCH_DATABASE_URL` to a connection URL such as `postgres://user:password@host:5432/lakewatch`. Create the database first and grant the service permission to create and manage its own tables. Compose forwards this variable. A server running on the Docker Desktop host is reachable from the container at `host.docker.internal`.

## Watch both engines on one table

Run `docker compose run --rm mixed-smoke` with the updated service running. Open the printed `smoke.mixed_*` dataset and choose **Go live**. Three Flink jobs and two Spark queries read the same Iceberg snapshots at different speeds. One Flink job restores an earlier savepoint before catching up. See [integration tests and memory measurements](docs/testing.md) for the scenario, maintenance checks and a benchmark with 10,000 readers.

## Watch a Flink reader

With Lakewatch running locally, run `docker compose run --rm flink-smoke`. Open [Datasets](http://127.0.0.1:7878/?page=datasets), select a `smoke.iceberg_*` table and choose **Go live**. Two local MiniCluster jobs run in sequence, each for 30 seconds. The first runs without checkpointing and the second enables it. Each reads six splits per snapshot with three parallel Flink readers and a print sink. In **Consumers**, expand one reader to inspect its source workers. Use `LAKEWATCH_FLINK_MODE=rescale` to test a savepoint restore from three readers to two. See the [Flink module](flink/README.md) for the client contract, individual modes and runs up to 20 minutes.

## Watch a Spark reader

The [Spark Structured Streaming add-on](spark/README.md) observes a named Iceberg micro-batch query on the driver. Register it before starting the query and remove it without changing the query checkpoint. Run `docker compose run --rm spark-smoke` against an updated Lakewatch server to exercise plain Spark, a monitored restore and a final restore after removal.

Spark may include `spark_batch` on `consumer.progress` and `consumer.processed`. It carries the batch ID, ending revision, exclusive file position and optional added-file count, input rows, trigger duration and row rates. Partial batches leave lag at the last completed snapshot. The reader detail and graph inspector only show engine-specific sections when the corresponding data exists.

## Send two reports

Run this PowerShell example against the main service. Open the dashboard and select **orders-rollup**. The reported head is one revision, 1.25 MB, and 200 records ahead of the processed snapshot.

```powershell
$endpoint = "http://127.0.0.1:7878/api/v1/events"
$observation = @{
  event_id = "orders-observation-001"
  type = "revision.observed"
  dataset = "sales.orders"
  format = "Iceberg"
  consumer = "orders-rollup"
  observed_head = $true
  operation = "append"
  revision = "92841"
  parent = "72036"
  records = 200
  bytes = 1250000
  files = 1
}
$processed = @{
  event_id = "orders-read-001"
  type = "consumer.processed"
  dataset = "sales.orders"
  consumer = "orders-rollup"
  instance = "worker-1"
  revision = "72036"
}
foreach ($report in $observation, $processed) {
  Invoke-RestMethod -Uri $endpoint -Method Post -ContentType "application/json" -Body ($report | ConvertTo-Json)
}
```

Send a second processing completion with a fresh event ID and revision `92841` to catch up. Select **Connect** in the UI for copyable JSON examples.

## Reporter contract

POST one JSON object to `/api/v1/events`, or call `lakewatch.v1.Ingestion/Report` using [the protobuf definition](proto/lakewatch.proto). The HTTP field `type` maps to protobuf `kind`. Both transports limit messages to 16 KiB.

Every report needs a globally unique `event_id`, a `dataset` qualified across catalogs, and an event type. The `reference` defaults to `main`. The optional `format` is a consistent string per dataset. IDs are opaque, trimmed strings up to 256 bytes. Send Iceberg snapshot IDs as strings to preserve precision.

| Type | Required additional fields | Effect |
| --- | --- | --- |
| `revision.observed` | `revision` | Record lineage and optionally set `observed_head: true` to advance the reference |
| `revision.expired` | `revision` | Mark a confirmed snapshot expiration without moving any pointer |
| `reference.updated` | `revision` | Move a reference, including an intentional rollback |
| `consumer.processed` | `consumer`, `revision` | Advance the last fully processed snapshot, the primary lag position |
| `consumer.checkpoint` | `consumer`, `revision` | Record the position covered by a completed checkpoint, when available |
| `consumer.progress` | `consumer`, `current` | Report processing and optional `next` without advancing either completed position |

Readers can include their `consumer` on metadata reports. Metadata alone creates no reader position. Set `timestamp_ms` to the discovery time and `committed_at_ms` to the snapshot commit time. For backfill, omit `observed_head`. Only send `revision.expired` when the source confirms expiration. Disappearance from a limited history window is insufficient. Legacy `revision.committed` and `heartbeat` messages remain accepted for compatibility.


- Include optional `instance` and `engine` on consumer reports. Keep the instance stable across its reports. Omit the instance to represent a group-level position.
- Revision reports take an optional `parent` or `root: true` for a confirmed origin. Omit both for incomplete lineage. Optional `records`, `bytes`, and `files` are nonnegative incremental counts for that revision.
- Use `timestamp_ms` for the actual event time in Unix milliseconds. The server defaults to arrival time and rejects clocks more than 30 seconds ahead. Later timestamps win for each position, with arrival order breaking ties. A processing completion clears older in-flight progress. Subsequent checkpoint acknowledgements update the recovery position independently.
- On a processing completion, optionally include `processed_bytes`, `processed_records`, and `duration_ms` for that completed interval. These are deltas. Send them once per interval. Checkpoint-only readers can include them on checkpoints until they start reporting processing completions. Replayed work counts toward measured totals. Last throughput divides measured bytes by that interval's duration.
- While the ID is retained, retry the same payload with the same event ID. Success returns the ID and a `duplicate` boolean. Reusing an ID with different data, contradictory lineage, and cycles return HTTP 409. Invalid fields return 400 or 422.
- `GET /api/v1/overview?range=60` returns current positions, lag, status, and activity buckets. Supported ranges in minutes are 15, 60, 360, and 1440. The range affects the chart only. `GET /api/v1/events` returns the latest 100 accepted reports in reverse arrival order. `GET /healthz` checks the writer task.

### Parallel sources

The Flink client includes the optional `run_started_ms` on each report. It is the coordinator start time in Unix milliseconds. A newer run for the same consumer, instance, dataset and reference clears the previous run's live positions, worker details, replay marker and measured work. Historical reports and table ancestry follow normal retention. Delayed reports from earlier runs cannot move the current reader. Use synchronized clocks and one active coordinator per reader identity. Update Lakewatch before deploying clients that send this field.

Keep `dataset`, `reference` and `consumer` stable for the logical source. The Flink wrapper sends one source-level position and omits the instance. An optional `split_progress` on `consumer.progress` or `consumer.processed` gives the revision, total splits, number finished and a list of workers. A worker reports its subtask index, currently assigned split number and revision, last finished split number and revision, and completion count since the coordinator started. A zero split number indicates no assignment. A new summary replaces the previous worker list. Completed checkpoints leave the worker view unchanged.

Split numbers are display labels local to a plan. Neither the subtask index nor the split number is a durable reader identity. The source can be reading multiple snapshots concurrently. The source-level pointer advances only through consecutive finished plans. Lag, retention and telemetry use this single reader position.

## Reading the dashboard

**Processing lag** counts parent edges from the observed head to the last fully processed snapshot. The overview returns this position in `processed`, its time in `processed_ms` and its distance in `lag`. For older readers that only send checkpoints, the last checkpoint supplies the position until the first explicit processing completion. The `lag_source` field identifies `processed`, `checkpoint` or null. In-flight work alone leaves lag unknown.

**Checkpoint lag** measures distance from the last confirmed checkpoint to the same head. The API returns `checkpoint_lag: null` when the reader has never reported a checkpoint. Otherwise expand the reader and open **Checkpoint lag** to see the recovery position and distance. A reader can be fully caught up while its checkpoint is behind.

The commit time gap compares commit timestamps. For append readers, file, record and byte lag require counts on every outstanding append. Use the snapshot summary’s `operation`. A `replace` rewrite adds zero outstanding data but remains a physical revision. A `delete` or `overwrite` makes outstanding append totals unknown across that interval. Missing operation preserves legacy incremental-count semantics. A missing edge or position yields unknown lag. When a path reaches a link removed by Lakewatch retention, the API sets `lag.history_evicted` on the overview and `history_evicted` on the lineage pointer. Lag measurements are null and omitted from OTLP. The reader position stays visible. Reporting the missing links with new observation IDs or advancing the reader into known history restores the measurable lag. Local eviction alone never marks a snapshot expired or a branch diverged. A known position outside the head’s complete ancestry is marked diverged. The maximum excludes unknown values.

The table starts with the largest known byte lag. Expand any row to see the processed snapshot, in-flight position, expected next revision, head, and exact counts. Numeric headers sort by unrounded values. The blue bars compare bytes with the largest known value across all positions. The filter applies to the table, leaving the overall maximum unchanged.

- Byte sizes use decimal units (1 MB = 1,000,000 bytes). A dash means the value is unavailable. A measured zero displays as `0 B`.
- Time lag compares commit times. Head seen measures the age of the last reference observation. Every reader may have stopped polling, so zero lag only describes the last observed head.
- Pace compares logical bytes advanced at processing completions and bytes added at the head over a recent 30 second to 5 minute window. Catch-up time divides remaining bytes by positive net pace. Estimates are omitted for missing counts, replay, expired endpoints or a head or processing completion older than two minutes.
- Within a run, a processed position moving to a proven ancestor shows replay until the previous position is reached or passed. A new run starts fresh even when restoring an older savepoint.
- The JSON API retains raw counts, milliseconds, and its existing status field for compatibility. The dashboard uses measurements and positions.

## Dataset revision graph

Open **Datasets** and choose a dataset. The graph opens on a static view of the latest 100 distinct revision reports. Pick 10, 25, 50, 100, 250, or 500. The first view focuses on recent nodes. Use **Fit** to see the whole window, **Latest** to return to the head, or drag the minimap to navigate. Drag a node to arrange it locally. Moving a card never writes to the dataset. Reset, reload, or change the dataset or window to discard layout changes.

Select a revision for metadata or a branch or tag to jump to its pointer. Arrows follow reported parent relationships. A fork means multiple distinct children share a parent. A dashed incoming line means the parent is outside the loaded window or lacks a revision report. Unlinked nodes have no reported parent. Lakewatch does not infer edges from IDs or timestamps.

Use **Consumer** beside **Fit** to search readers by name, instance, branch or snapshot ID. Selecting a reader centers its marker and opens its details. If the pointer falls outside the loaded window, the graph expands to the last 500 revisions. Older pointers remain available in the inspector. **Fit** shows all loaded revisions and **Latest** returns to the newest ones.

The marker follows `current` when available and otherwise the last processed position. In-flight and expected next revisions do not reduce processing lag. The graph ignores heartbeat-only readers and does not show liveness. **Go live** polls every 1.5 seconds in the foreground and animates reported changes. **Pause** freezes this view. If reports arrive faster than polling, the graph may skip intermediate positions.

Use `GET /api/v1/lineage?dataset=sales.orders&limit=100` to read the same window. The limit is 1–500, ordered by commit time or earliest observation when no commit has been reported. References and consumers outside the window remain listed. Send optional `revision_type` on a commit or observation to label a node, for example `manifest`. Iceberg defaults to `snapshot`, other formats to `revision`.

For a branch fork, send an observation with `observed_head: true`, a different `reference` and the shared `parent`. To display a tag, report the pointer explicitly.

```json
{
  "type": "reference.updated",
  "event_id": "orders-release-2026-12",
  "dataset": "sales.orders",
  "reference": "release",
  "reference_type": "tag",
  "revision": "92841"
}
```

New references default to branches. A tag can move through another explicit reference update. An observed branch head cannot advance a tag.

## Retention and storage

Open **Storage** to see the 50 MB cap, allocated bytes, the actual oldest report per table, and the last size-based rollover. **Activity** lets you start at either end and browse beyond the latest 100 reader reports. The available history uses receipt time. It can contain gaps after selective cleanup and can be shorter than the configured retention period.

The storage budget is a positive integer in decimal MB. The backend determines what counts toward it.

- **Memory** counts the used Arrow buffers, including the open batch, sequence numbers, receipt times, event IDs, dataset names, Protobuf bodies and offsets. Rust keeps the reader projection and retry lookup separately. Allow extra RAM for those, reserved capacity, the executable and temporary SQL work. DataFusion queries a snapshot of the batches for the Storage panel. A batch closes at 512 reports or approximately 48 kB. By default, Lakewatch evicts the oldest complete batches at capacity until usage falls to 95% or less.
- **PostgreSQL** counts all five Lakewatch tables, their indexes and TOAST. **SQLite** counts the dedicated database file. Allow extra space for temporary copies during migration or repacking, journals, WAL and unrelated database objects.

### Choose the eviction order

`LAKEWATCH_EVICTION_POLICY=OLDEST_FIRST` is the default. It ignores UI activity. To favor tables people open, set `LAKEWATCH_EVICTION_POLICY=UI_BEHAVIOR` and restart. This only changes which reports go first under capacity pressure.

1. Tables nobody has opened lose history first.
2. Tables viewed less recently lose history before more recently viewed ones.
3. Within equal priority, including all never-viewed tables, receipt time and sequence break ties. Arrow batches containing multiple tables are filtered by row.

Opening a dataset explicitly, selecting a snapshot, or expanding a reader updates one server timestamp per table. The dashboard sends only the dataset name to `POST /api/v1/storage/view`. Opening the automatically selected default graph, polling, live refreshes and incoming reports do not update the timestamp. No user identifiers, sessions or click logs are stored. Only enable this on a trusted dashboard because a client able to call that endpoint can influence eviction order. The server rejects view writes when the option is off.

**Storage** shows **Last viewed** per table when enabled. The API returns `policy.eviction_policy` and `tables[].last_viewed_ms`. PostgreSQL and SQLite preserve these timestamps across restarts. In-memory mode resets them on restart. The configured age limits still apply to every table.

### See eviction in the demo

Set `LAKEWATCH_DEMO_STORAGE_BUDGET_MB=1` in the Compose `.env` and run `docker compose --profile demo up -d --build`. To also test view priority set `LAKEWATCH_DEMO_EVICTION_POLICY=UI_BEHAVIOR`. These overrides apply only to the simulator. The simulated `orders-audit` reader stays on the first snapshot to demonstrate unknown lag after eviction. Its initial reports exceed 1 MB. Open [Storage](http://127.0.0.1:7879/?page=storage) to see how many reports were evicted, the last eviction and how far back Activity can go. The time window starts at receipt, so the simulated history loaded at startup initially spans just a few seconds. Remove the overrides to inherit the main settings.

`GET /api/v1/storage` exposes `engine`, `cap_bytes`, `allocated_bytes`, `oldest_ms`, `rolled_reports`, `last_roll_count` and `last_roll_ms`. Eviction counters exclude age expiry and manual cleanup. Memory mode also reports `arrow_batches`. Its per-table sizes exclude the three shared end offsets per batch (12 bytes).

### Change the limits

Set these environment variables before starting Lakewatch. In PowerShell use the following commands.

```powershell
$env:LAKEWATCH_RETENTION_DAYS = "7"
$env:LAKEWATCH_RETENTION_RULES = '{"sales.orders":{"days":14,"consumers":{"orders-rollup":3}}}'
$env:LAKEWATCH_STORAGE_BUDGET_MB = "50"
docker compose up -d --build lakewatch
```

- Positive days only. Rules match exact dataset and consumer names across instances and references. Raw reports use the consumer override, then table rule, then global default. Age starts at receipt. Unpinned snapshot metadata follows the table rule.
- For persistent storage, Lakewatch enforces the size limit on startup and during ingestion and cleanup. When allocation exceeds the limit it first reclaims unused space, then rolls off reports in batches using the selected eviction policy, targeting about 5% free space. The cap takes precedence over all age rules. A rollover cancels outstanding cleanup previews.
- Age cleanup runs on startup and hourly. Persistent backends save a recovery snapshot and remove eligible reports in one transaction. Latest reader positions, branch/tag heads, cumulative totals and recent activity aggregates survive. Reader positions and pace samples never pin ancestry. Lakewatch retains a boundary marker when a parent link is pruned. If protected state plus one retained report cannot fit in the persistent database, the write fails with HTTP 507 or gRPC RESOURCE_EXHAUSTED. Increase the cap in that case.
- **Preview cleanup** counts raw reports matching table, consumer, type and age. Confirming clears just those IDs. A newer preview, scheduled cleanup, restart or two-minute timeout invalidates the token. Manual cleanup leaves graph state intact. Freed pages can be reused and allocated size may stay flat or grow when state is first saved.
- Clearing, rolling off or aging out an event removes its retry ID. Resubmitting it can count work twice. Size both limits for the retry horizon. Lakewatch never expires Iceberg snapshots itself.
- `GET /api/v1/storage` returns usage. Limit access to the administrative `POST /api/v1/storage/view`, `POST /api/v1/storage/preview` and `POST /api/v1/storage/clear` endpoints through a trusted gateway. The preview token prevents accidental selection changes and provides no authentication.

### On disk

Lakewatch stores each dataset name once in `lakewatch_datasets`, alongside its optional last view time. Each row in `lakewatch_events` holds a four-byte dataset key, a unique event ID, sequence, receipt time and original body length. SQL can count reports by table and look up retry IDs without decoding report bodies.

Rust writes each new Protobuf body to `lakewatch_hot`. Once at least 100 newer reports exist, Lakewatch moves a group of 100 older bodies into a Zstd-compressed batch in `lakewatch_payloads`. A batch can span datasets. Cleanup drops fully selected batches and rewrites only affected partial batches. On PostgreSQL, every 500th sequence also rebuilds the small recent-report table in the same transaction to reclaim space. The recovery snapshot in `lakewatch_state` uses Zstd-compressed JSON. These binary values use ordinary PostgreSQL `BYTEA` or SQLite `BLOB` columns. No database extension or client change is required.

**Storage** shows the actual allocation against the cap. The compression comparison covers report bodies only (`body_bytes` → `stored_body_bytes`), including bodies still stored individually. The table breakdown and cleanup previews count uncompressed bodies, event IDs and dataset keys (`report_bytes`). Shared compression, index pages and database overhead make disk savings different from those counts.

Back up all Lakewatch tables together before upgrading. First startup converts either the old JSON schema or the individual Protobuf schema in a transaction. Older releases cannot open the new format. Allow space for both versions during migration. The PostgreSQL role must own the tables for migration and be able to create temporary tables and truncate Lakewatch tables. Repacking holds an exclusive lock on the affected tables while copying back retained data. Use a dedicated SQLite file with full auto-vacuum, which Lakewatch enables at startup.

## OpenTelemetry

Set `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` to an OTLP/gRPC collector address such as `http://collector:4317` reachable from the service. HTTPS uses bundled WebPKI roots. Set `OTEL_METRIC_EXPORT_INTERVAL` in milliseconds (default 60000, minimum 1000). Export stays disabled without an endpoint. The Compose demo does not inherit these settings.

The Rust service emits `lakewatch.reader.*` metrics with dataset, branch, consumer and optional stable instance attributes. No snapshot IDs are exported. Missing measurements are omitted. Readers without a reported checkpoint emit no checkpoint series. Set `LAKEWATCH_OTEL_CHECKPOINT_LAG=false` to suppress the four checkpoint lag gauges globally. This defaults to true and leaves checkpoint age and expiration reporting independent. Collector failures are logged independently of ingestion.

| Suffix | Meaning |
| --- | --- |
| `lag.bytes`, `lag.records`, `lag.snapshots`, `lag.seconds` | Processing lag in logical data, physical distance and commit time gap |
| `checkpoint.lag.bytes`, `checkpoint.lag.records`, `checkpoint.lag.snapshots`, `checkpoint.lag.seconds` | Optional lag from the last confirmed checkpoint to the head |
| `processed.bytes`, `processed.records` | Monotonic cumulative sums of reported work |
| `processed.rate`, `snapshot.duration` | Last measured throughput in bytes/s and completed interval duration in seconds |
| `advance.rate`, `incoming.rate`, `catch_up.duration` | Logical bytes/s advanced and added, estimated seconds to head |
| `processed.age`, `checkpoint.age`, `head.age` | Seconds since processing completion, checkpoint report and head observation |
| `replaying`, `checkpoint.expiration_confirmed` | 1 when observed, otherwise 0. An unconfirmed expiration does not prove availability. |
| `spark.batch.input.rows`, `spark.batch.duration` | Reported micro-batch input rows and duration in seconds |
| `spark.batch.input.rate`, `spark.batch.processed.rate` | Spark input and processing rates in rows per second |
| `spark.batch.file.position`, `spark.batch.files` | Exclusive file offset and added file count of the ending snapshot |

## Scope and testing

Basic Auth is optional and configured through deployment. Set `LAKEWATCH_BASIC_USER` and either `LAKEWATCH_BASIC_PASSWORD_FILE` or `LAKEWATCH_BASIC_PASSWORD` on the server and reporters. Keep the default open deployment on loopback. Use a TLS gateway for remote access. The demo simulates reporters. The [Flink source wrapper](flink/README.md) observes streaming Iceberg plans and split acknowledgements on the coordinator. It preserves native Iceberg checkpoint state. Removing the wrapper and JAR stops reporting and leaves the source restorable with the same UID.

For persistent storage, use one server per database. SQLite takes an exclusive lock and PostgreSQL uses a session advisory lock. Startup loads the last saved state and replays subsequent reports. Back up all five tables together. There is no multi-replica coordination. Restart the service after a database write failure to rebuild its view.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
# Set LAKEWATCH_TEST_POSTGRES to a disposable PostgreSQL database and
# LAKEWATCH_TEST_CAP_POSTGRES and LAKEWATCH_TEST_UI_POSTGRES to separate empty disposable databases.
cargo test --locked -- --include-ignored
```
