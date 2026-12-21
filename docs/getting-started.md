# Your first reader

Start with the simulator for a quick tour, or run real Spark and Flink jobs on a disposable Iceberg table. From a checkout of Lakewatch, run the commands below in the repository root. The localhost examples assume default paths and authentication disabled.

## Run locally

With Docker Compose, Python 3.11+ and mise installed, review the checkout's `mise.toml` and run

```sh
mise trust
mise install
mise run up
mise run demo
```

Use `mise run stop` to stop both services and keep volumes. For the equivalent Docker-only start, run

```sh
docker compose --profile demo up -d --build
```

| Service | Dashboard and HTTP | gRPC | Storage |
| --- | --- | --- | --- |
| Lakewatch | [127.0.0.1:7878](http://127.0.0.1:7878/) | 127.0.0.1:50051 | Arrow + DataFusion by default |
| Demo | [127.0.0.1:7879](http://127.0.0.1:7879/) | 127.0.0.1:50052 | Isolated Arrow + DataFusion |

Use `docker compose up -d --build` to start only Lakewatch. Stop both with `docker compose --profile demo down`.

**Memory storage is volatile.** With `LAKEWATCH_DATABASE_URL=memory`, reports, reader positions, totals and retry IDs reset when the process exits. Set a PostgreSQL URL for durability. Switching backends leaves existing databases untouched and starts a separate history.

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
| `--max-report-bytes` | `LAKEWATCH_MAX_REPORT_BYTES` | `1048576` |
| `--grpc` | `LAKEWATCH_GRPC` | `127.0.0.1:50051` |
| `--database-url` | `LAKEWATCH_DATABASE_URL` | `memory` |
| `--storage-budget-mb` | `LAKEWATCH_STORAGE_BUDGET_MB` | `50` |
| `--retention-days` | `LAKEWATCH_RETENTION_DAYS` | `7` |
| `--eviction-policy` | `LAKEWATCH_EVICTION_POLICY` | `OLDEST_FIRST` |

Compose reads `.env` from the project directory. Copy [the example](../.env.example) if you need a starting point. The native executable accepts environment variables and command-line flags directly.

For PostgreSQL, set `LAKEWATCH_DATABASE_URL` to a connection URL such as `postgres://user:password@host:5432/lakewatch`. Create the database first and grant the service permission to create and manage its own tables. Compose forwards this variable. A server running on the Docker Desktop host is reachable from the container at `host.docker.internal`.

## Watch both engines on one table

Run `docker compose run --rm mixed-smoke` with the updated service running. Open the printed `smoke.mixed_*` dataset and choose **Go live**. Three Flink jobs and two Spark queries read the same Iceberg snapshots at different speeds. One Flink job restores an earlier savepoint before catching up. See [integration tests and memory measurements](testing.md) for the scenario, maintenance checks and a benchmark with 10,000 readers.

## Watch a Flink reader

With Lakewatch running locally, run `docker compose run --rm flink-smoke`. Open [Datasets](http://127.0.0.1:7878/?page=datasets), select a `smoke.iceberg_*` table and choose **Go live**. Two local MiniCluster jobs run in sequence, each for 30 seconds. The first runs without checkpointing and the second enables it. Each reads six splits per snapshot with three parallel Flink readers and a print sink. In **Consumers**, expand one reader to inspect its source workers. Use `LAKEWATCH_FLINK_MODE=rescale` to test a savepoint restore from three readers to two. See the [Flink module](../flink/README.md) for the client contract, individual modes and runs up to 20 minutes.

## Watch a Spark reader

The [Spark Structured Streaming add-on](../spark/README.md) observes a named Iceberg micro-batch query on the driver. Register it before starting the query and remove it without changing the query checkpoint. Run `docker compose run --rm spark-smoke` against an updated Lakewatch server to exercise plain Spark, a monitored restore and a final restore after removal.

Spark may include `spark_batch` on `consumer.progress` and `consumer.processed`. It carries the batch ID, ending revision, exclusive file position and optional added-file count, input rows, trigger duration and row rates. Partial batches leave lag at the last completed snapshot. The reader detail and graph inspector only show engine-specific sections when the corresponding data exists.

## Follow Hudi readers

Select **analytics.clickstream** in the demo on port 7879. This simulated Hudi table shows Flink and Spark at different points on one timeline. The demo supplies illustrative sizes. Real Hudi readers can report a distance in instants with unknown byte lag.

With the main server on port 7878, run the two smoke tests separately. Each creates a disposable test table.

```sh
docker compose run --rm hudi-spark-smoke
docker compose run --rm hudi-flink-smoke
```

See [Hudi on Spark](../hudi-spark/README.md) for the query listener and [Hudi on Flink](../hudi-flink/README.md) for the Source V2 wrapper and file-backed MiniCluster tests.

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
