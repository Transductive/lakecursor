# Lakewatch

**Where is each streaming reader on your Iceberg or Hudi table?**

Lakewatch is a reader observability tool by **[Transductive](https://github.com/Transductive)**.
Follow Flink and Spark consumers through Iceberg snapshots or Hudi completion
instants. Compare the last processed position with the latest observed write
and the point where a reader could resume.

**Rust · Apache Iceberg · Apache Hudi · Apache Flink · Apache Spark · OpenTelemetry**

The service receives metadata from readers. It needs no table credentials, producer
integration or heartbeats. Run it in memory with Arrow and DataFusion, or connect
PostgreSQL to keep history across restarts.

## A First Look

A table adds 12 MB, compacts its files, then adds another 8 MB. A reader that
finished before all three commits is **three snapshots and 20 MB behind**.
Once it processes the first append, two snapshots and 8 MB remain. Crossing
the rewrite leaves one snapshot and the same 8 MB.

```text
sales.orders / main

  41 ──────── 42 ──────── 43 ──────── 44
  │           +12 MB      rewrite     +8 MB
  │                       │           │
  checkpoint              processed   head
```

The reader above has **8 MB of processing lag** and **20 MB of checkpoint lag**.
Without a checkpoint, only processing lag appears. If the history between two
positions has been evicted, Lakewatch keeps the pointer and marks the distance unknown.

## Get Started

With Docker Compose and access to the private repository, try the simulator first.

```sh
git clone https://github.com/Transductive/lakewatch.git
cd lakewatch
docker compose --profile demo up -d --build
```

Open the [demo dashboard](http://127.0.0.1:7879/?page=datasets).
Choose **Consumer** to locate a reader, then **Go live** to follow its next move.

To try real Iceberg readers against the separate service on port 7878, run

```sh
docker compose run --rm mixed-smoke
```

Open [Datasets](http://127.0.0.1:7878/?page=datasets) and select the printed
`smoke.mixed_*` table. Three Flink jobs and two Spark queries share one table.
Watch one Flink job restore an earlier savepoint, move backward and catch up.
The smoke data lives in memory until the service stops.

## Connect a Reader

Build the Java 17 add-ons with `docker compose run --rm sdk`.
Extract `dist/lakewatch-sdk-v1.tar.gz` and add the runtime JAR for your table format and engine.
The archive also includes Javadocs, the wire contract and example reports.
The current `0.1.0-SNAPSHOT` builds from source.

The reader JAR sends JSON over HTTP(S). `lakewatch` means `http://lakewatch:7878/`. A URL such as `https://metrics.example.org/lakewatch/` preserves the gateway prefix.

For gRPC, add `lakewatch-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakewatch:50051` or `grpcs://metrics.example.org` (TLS, port 443). With the optional JAR, HTTP(S) starts with JSON and uses binary Protobuf for later reports when the server advertises `application/protobuf` in `Accept-Post`. The URL and TLS settings stay the same. An HTTP 415 response switches the sender back to JSON for that registration.
The server limits each report to 1 MiB by default. Set `LAKEWATCH_MAX_REPORT_BYTES` to adjust this independently of the storage budget.

### Iceberg on Apache Flink

Wrap an existing streaming Iceberg source before passing it to `env.fromSource`.
Keep the original source UID when restoring from a savepoint.

```java
import io.transductive.lakewatch.LakewatchClient;
import io.transductive.lakewatch.LakewatchIceberg;

var reader = new LakewatchClient.Config(
    "lakewatch", "prod.sales.orders", "orders-audit", "main");
var source = LakewatchIceberg.wrap(iceberg, reader);
```

The coordinator reports split assignments and consecutive completed plans.
Iceberg owns the checkpoint format. See the [Flink guide](flink/README.md)
for parallelism, restore behavior and connector compatibility.

### Iceberg on Apache Spark

Attach the listener to the driver before starting a named query. Use a single
incremental Iceberg source and a checkpoint directory unique to the query.

```java
import io.transductive.lakewatch.LakewatchSpark;

String table = "prod.sales.orders";
var orders = spark.readStream().format("iceberg").load(table);
try (var watch = LakewatchSpark.watch(
        spark, "lakewatch", "orders-rollup", table)) {
    var query = orders.writeStream().queryName("orders-rollup")
            .format("parquet").option("path", outputPath)
            .option("checkpointLocation", checkpointPath).start();
    query.awaitTermination();
}
```

A partial batch shows its file position while processing lag stays at the last
completed snapshot. The [Spark guide](spark/README.md) covers offsets, durable
checkpoint reporting and the extra metadata refresh per advancing batch.

### Apache Hudi

For a Hudi table at version 8 or later, start with the [Spark listener](hudi-spark/README.md)
or the [Flink Source V2 wrapper](hudi-flink/README.md). Both use completed write
instants. A Spark batch reports rows and duration when available. Flink advances
after the workers acknowledge the splits. The dashboard can show the distance
in instants even when byte counts are unknown.

## Features and Scope

| Component | Current support |
| --- | --- |
| [Snapshot graph](docs/readers.md) | Branches, tags, forks, compaction and confirmed expiration |
| [Flink](flink/README.md) | Flink 1.20.6, Iceberg 1.10.2, streaming sources |
| [Spark](spark/README.md) | Spark 3.5.7, Scala 2.12, Iceberg 1.10.2, single-source micro-batches on main |
| [Hudi on Spark](hudi-spark/README.md) | Hudi 1.2.1, Spark 3.5.7, single-source micro-batches |
| [Hudi on Flink](hudi-flink/README.md) | Hudi 1.2.1, Flink 1.20.6, streaming Source V2 |
| [Reader SDK v1](proto/SDK-v1.md) | HTTP JSON, HTTP Protobuf and optional gRPC, retries, optional engine-specific details |
| [Storage](docs/storage.md) | Arrow, PostgreSQL and SQLite, seven days and 50 MB by default |
| [OpenTelemetry](docs/observability.md) | Processing lag, optional checkpoint lag and observed work |
| [Deployment](deploy/README.md) | Basic Auth, reverse proxies and an optional Java forward proxy |

## The Field Guide

- [Run locally and send your first reports](docs/getting-started.md)
- [Read the graph and interpret lag](docs/readers.md)
- [Build your own reporter](docs/protocol.md)
- [Reproduce the 10,000-reader benchmark](docs/testing.md)
- [Build the static field guide and Java API references](site/README.md)

## Develop with Lakewatch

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

The [Actions workflows](.github/workflows) verify the server, all four connectors
and the static documentation. The site stays in private build artifacts.
Version tags produce a private release with the server image, SDK and field guide.
