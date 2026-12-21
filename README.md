# Lakewatch

**Using an open table format like Iceberg or Hudi? See how far your streaming reader is from the latest commit.**

Lakewatch is a reader observability tool by **[Transductive](https://github.com/Transductive)**.
Follow Flink and Spark consumers through Iceberg snapshots or Hudi completion
instants. Compare the last processed position with the latest observed write
and the point where a reader could resume.

**Rust · Apache Iceberg · Apache Hudi · Apache Flink · Apache Spark · OpenTelemetry**

The service receives metadata from readers. It needs no table credentials, producer
integration or heartbeats. Run it in memory with Arrow and DataFusion, or connect
PostgreSQL to keep history across restarts.

[Field guide](https://transductive.github.io/lakewatch/) · [API Reference](https://transductive.github.io/lakewatch/docs/api/) · [Latest release](https://github.com/Transductive/lakewatch/releases/latest)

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

For a quick demo on Linux amd64, download `lakewatch-linux-amd64.tar.gz` from
[the 0.0.1 release](https://github.com/Transductive/lakewatch/releases/tag/v0.0.1),
check it against `SHA256SUMS` and run

```sh
docker load -i lakewatch-linux-amd64.tar.gz
docker run --rm -p 127.0.0.1:7879:7878 lakewatch:v0.0.1 --demo
```

Open [the simulator](http://127.0.0.1:7879/) to follow the sample readers.

### Build from source

With Docker Compose, a Rust toolchain with a linker and [mise](https://mise.jdx.dev/), run these from the checkout. Review the task definitions before trusting a fresh checkout.

```sh
git clone https://github.com/Transductive/lakewatch.git
cd lakewatch
mise trust
mise install
mise run demo
```

Open the [demo dashboard](http://127.0.0.1:7879/?page=datasets).
Choose **Consumer** to locate a reader, then **Go live** to follow its next move.

To watch Flink and Spark read Iceberg from a temporary RustFS S3 bucket, run

```sh
mise run smoke:mixed
```

Open [Datasets](http://127.0.0.1:7878/?page=datasets) and select the printed
`smoke.mixed_*` table. Three Flink jobs and two Spark queries share one table.
Watch one Flink job restore an earlier savepoint, move backward and catch up.
The task stops the temporary object store and leaves the dashboard on port 7878.
For Docker alone, run `docker compose --profile smoke up --build`. The [smoke guide](docs/testing.md) describes the images and checks.

## Connect a Reader

Build the Java 17 add-ons with `mise run sdk`.
Extract `dist/lakewatch-sdk-v1.tar.gz` and add the runtime JAR for your table format and engine.
The archive also includes Javadocs, the wire contract and example reports.
Lakewatch `0.0.1` uses the v1 reader protocol.

The reader JAR sends JSON over HTTP(S). `lakewatch` means `http://lakewatch:7878/`. A URL such as `https://metrics.example.org/lakewatch/` preserves the gateway prefix.

For gRPC, add `lakewatch-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakewatch:50051` or `grpcs://metrics.example.org` (TLS, port 443). With the optional JAR, HTTP(S) starts with JSON and uses binary Protobuf for later reports when the server advertises `application/protobuf` in `Accept-Post`. The URL and TLS settings stay the same. An HTTP 415 response switches the sender back to JSON for that registration.
The server limits each report to 1 MiB by default. Set `LAKEWATCH_MAX_REPORT_BYTES` to adjust this independently of the storage budget.

### Iceberg on Apache Flink

Wrap an existing streaming Iceberg source before passing it to `env.fromSource`.
Keep the original source UID when restoring from a savepoint.

```java
import io.transductive.lakewatch.LakewatchIceberg;

var source = LakewatchIceberg.wrap(iceberg, "lakewatch", "orders-audit");
```

The coordinator derives the table and branch from Iceberg. It reports split assignments and consecutive completed plans.
Iceberg owns the checkpoint format. See the [Flink guide](flink/README.md)
for parallelism, restore behavior and connector compatibility.

### Iceberg on Apache Spark

Wrap Spark's configured reader just before `load`. Use a single incremental source on the main branch. The returned DataFrame and query belong to Spark.

```java
import io.transductive.lakewatch.LakewatchSpark;

String name = "orders-rollup";
var orders = LakewatchSpark.watch(
        spark.readStream().format("iceberg"), "lakewatch", name)
        .load("prod.sales.orders");

var query = orders.writeStream().queryName(name)
        .format("parquet").option("path", outputPath)
        .option("checkpointLocation", checkpointPath).start();
query.awaitTermination();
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

Run `mise tasks` for the full list. The local tasks use Docker, so a host Maven or Rust installation is optional.

| Task | What it does |
| --- | --- |
| `mise run demo` / `mise run up` | Start the isolated simulator on 7879 or the server on 7878 |
| `mise run smoke:flink` / `mise run smoke:spark` | Run the Iceberg reader suites against the local server |
| `mise run smoke:hudi-flink` / `mise run smoke:hudi-spark` | Write and consume Hudi tables |
| `mise run smoke:catchup` / `mise run smoke:mixed` | Watch a 100-snapshot backlog or five readers on a shared table |
| `mise run stop` | Stop the two local services and preserve volumes |
| `mise run example` / `mise run example:catchup` | Send sample reports to the local server and advance the reader |
| `mise run bench 10000` | Measure storage and process memory in a disposable instance |
| `mise run test:postgres` | Run Clippy and Rust tests, including disposable PostgreSQL |
| `mise run check` | Check workflows, versions, Rust, storage, Java, Javadocs and guide links |
| `mise run site:serve` | Serve the local guide at port 8788 |
| `mise run package` | Create the SDK, site, Linux amd64 image and checksums in `dist/` without publishing |

Mise delegates multi-step automation to [cargo xtask](xtask/src/main.rs). Run `mise run test:xtask` to check the task runner.

Start the server with `mise run up` before smoke tests. They send test reports to the selected deployment. Use an isolated instance. The five smoke suites run separately from `check` in CI. See [testing](docs/testing.md) for the scenarios.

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
and the static documentation. The main branch publishes the field guide to GitHub Pages.
Version tags publish the server image, SDK, field guide and checksums as GitHub Releases.

## Project information

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE) · [Third-party notices](NOTICE)
