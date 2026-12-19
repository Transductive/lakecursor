# Lakewatch

Lakewatch shows where streaming consumers are relative to the latest reported head of each dataset reference. Producers report commits. Consumers report checkpoints, work in progress, and liveness. Lakewatch never opens table data or needs catalog credentials.

The Rust binary serves the dashboard, embedded CSS and JavaScript, HTTP JSON API, and gRPC API. Axum and Tonic feed the same append-only event log. Askama renders the dashboard and SVG charts on the server. The browser refreshes the view every ten seconds while live.

## Run locally

From the repository root with Docker Desktop running, start the persistent service and an optional simulator.

```sh
docker compose --profile demo up -d --build
```

| Service | Dashboard and HTTP | gRPC | Storage |
| --- | --- | --- | --- |
| Lakewatch | [127.0.0.1:7878](http://127.0.0.1:7878/) | 127.0.0.1:50051 | SQLite volume `lakewatch-data` |
| Demo | [127.0.0.1:7879](http://127.0.0.1:7879/) | 127.0.0.1:50052 | Isolated in-memory SQLite |

Use `docker compose up -d --build` to start only the persistent service. Stop both with `docker compose --profile demo down`. The volume survives shutdown.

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
| `--database-url` | `LAKEWATCH_DATABASE_URL` | `sqlite://lakewatch.db?mode=rwc` |

For PostgreSQL, set `LAKEWATCH_DATABASE_URL` to a connection URL such as `postgres://user:password@host:5432/lakewatch`. Create the database first and grant the service permission to create its table. Compose forwards this variable. A server running on the Docker Desktop host is reachable from the container at `host.docker.internal`.

## Send two reports

Run this PowerShell example against the persistent service. Open the dashboard and select **orders-rollup**. The reported head is one revision, 1.25 MB, and 200 records ahead of the checkpoint.

```powershell
$endpoint = "http://127.0.0.1:7878/api/v1/events"
$commit = @{
  event_id = "orders-commit-001"
  type = "revision.committed"
  dataset = "sales.orders"
  format = "Iceberg"
  producer = "orders-writer"
  revision = "92841"
  parent = "72036"
  records = 200
  bytes = 1250000
  files = 1
}
$checkpoint = @{
  event_id = "orders-read-001"
  type = "consumer.checkpoint"
  dataset = "sales.orders"
  consumer = "orders-rollup"
  instance = "worker-1"
  revision = "72036"
}
foreach ($report in $commit, $checkpoint) {
  Invoke-RestMethod -Uri $endpoint -Method Post -ContentType "application/json" -Body ($report | ConvertTo-Json)
}
```

Send a second checkpoint with a fresh event ID and revision `92841` to catch up. Select **Connect** in the UI for copyable JSON examples.

## Reporter contract

POST one JSON object to `/api/v1/events`, or call `lakewatch.v1.Ingestion/Report` using [the protobuf definition](proto/lakewatch.proto). The HTTP field `type` maps to protobuf `kind`. Both transports limit messages to 16 KiB.

Every report needs a globally unique `event_id`, a `dataset` qualified across catalogs, and an event type. The `reference` defaults to `main`. The optional `format` is a consistent string per dataset. IDs are opaque, trimmed strings up to 256 bytes. Send Iceberg snapshot IDs as strings to preserve precision.

| Type | Required additional fields | Effect |
| --- | --- | --- |
| `revision.committed` | `producer`, `revision` | Add a successful commit and move the observed head |
| `revision.observed` | `revision` | Backfill lineage without moving the head |
| `reference.updated` | `revision` | Move a reference, including an intentional rollback |
| `consumer.checkpoint` | `consumer`, `revision` | Record durably completed work |
| `consumer.progress` | `consumer`, `current` | Report processing and optional `next` without advancing the checkpoint |
| `heartbeat` | Exactly one of `producer` or `consumer` | Update liveness |

- Include optional `instance` and `engine` on consumer reports. Keep the instance stable across its reports. Omit the instance to represent a group-level checkpoint.
- Revision reports take an optional `parent` or `root: true` for a confirmed origin. Omit both for incomplete lineage. Optional `records`, `bytes`, and `files` are nonnegative incremental counts for that revision.
- Use `timestamp_ms` for the actual event time in Unix milliseconds. The server defaults to arrival time and rejects clocks more than 30 seconds ahead. Later timestamps win for each position, with arrival order breaking ties. A checkpoint clears older in-flight progress.
- Retry the same payload with the same event ID. Success returns the ID and a `duplicate` boolean. Reusing an ID with different data, contradictory lineage, and cycles return HTTP 409. Invalid fields return 400 or 422.
- `GET /api/v1/overview?range=60` returns current positions, lag, status, and activity buckets. Supported ranges in minutes are 15, 60, 360, and 1440. The range affects the chart only. `GET /api/v1/events` returns the latest 100 accepted reports in reverse arrival order. `GET /healthz` checks the writer task.

## Reading the dashboard

Lag counts parent edges from the observed head to the durable checkpoint. The commit time gap compares commit timestamps. File, record, and byte totals require counts on every outstanding revision. A missing edge or checkpoint yields unknown lag. A known checkpoint outside the head’s complete ancestry is marked diverged. The maximum excludes unknown values.

The table starts with the largest known byte lag. Expand any row to see the actual checkpoint, processing position, expected next revision, head, and exact counts. Numeric headers sort by unrounded values. The blue bars compare bytes with the largest known value across all positions. The filter applies to the table, leaving the overall maximum unchanged.

- Byte sizes use decimal units (1 MB = 1,000,000 bytes). A dash means the value is unavailable. A measured zero displays as `0 B`.
- Time lag compares the commits at the checkpoint and the observed head. Last report measures the age of the latest consumer report, including heartbeats. The client can be reporting frequently while its checkpoint stays put.
- The JSON API retains raw counts, milliseconds, and its existing status field for compatibility. The dashboard uses measurements and positions.

## Dataset revision graph

Open **Datasets** and choose a dataset. The graph opens on a static view of the latest 100 distinct revision reports. Pick 10, 25, 50, 100, 250, or 500. The first view focuses on recent nodes. Use **Fit** to see the whole window, **Latest** to return to the head, or drag the minimap to navigate. Drag a node to arrange it locally. Moving a card never writes to the dataset. Reset, reload, or change the dataset or window to discard layout changes.

Select a revision for metadata or a branch or tag to jump to its pointer. Arrows follow reported parent relationships. A fork means multiple distinct children share a parent. A dashed incoming line means the parent is outside the loaded window or lacks a revision report. Unlinked nodes have no reported parent. Lakewatch does not infer edges from IDs or timestamps.

Select a consumer marker to inspect its position. The marker follows `current` when available and otherwise the last durable checkpoint. An expected next revision is a hint, and lag is always computed from the durable checkpoint. The graph ignores heartbeat-only readers and does not show liveness. **Go live** polls every 1.5 seconds in the foreground and animates reported changes. **Pause** freezes this view. If reports arrive faster than polling, the graph may skip intermediate positions.

Use `GET /api/v1/lineage?dataset=sales.orders&limit=100` to read the same window. The limit is 1–500, ordered by commit time or earliest observation when no commit has been reported. References and consumers outside the window remain listed. Send optional `revision_type` on a commit or observation to label a node, for example `manifest`. Iceberg defaults to `snapshot`, other formats to `revision`.

For a branch fork, send a commit with a different `reference` and the shared `parent`. To display a tag, report the pointer explicitly.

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

New references default to branches. A tag can move through another explicit reference update. Producer commits cannot advance a tag.

## Scope and testing

This version targets a trusted local environment. HTTP and gRPC have no built-in authentication or TLS. Keep them on loopback or isolate them behind an authenticated gateway. The demo simulates reporters. Flink and Spark adapters are separate future work.

Use one server per database. SQLite takes an exclusive lock and PostgreSQL uses a session advisory lock. Startup replays the log in pages into memory. Revision metadata and the disk log grow with history. There is no automatic retention or multi-replica coordination. Restart the service after a database write failure to rebuild its view.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
# With LAKEWATCH_TEST_POSTGRES set to a disposable PostgreSQL database
cargo test --locked -- --include-ignored
```
