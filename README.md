# Lakecursor

**Where are your streaming readers across Kafka and open table formats?**

Lakecursor is a reader observability tool by **[Transductive OSS](https://transductive.github.io/)**.
Follow Kafka and AutoMQ consumer groups alongside Flink and Spark readers of
Iceberg and Hudi. Spark 4.1 readers can also track Delta Lake change feeds.
See each reader's position and lag, plus its resume point when it reports a checkpoint.

When an AutoMQ Table Topic materializes Kafka records into Iceberg, Lakecursor
lets you observe a Kafka reader of that topic and direct Flink and Spark readers
of the resulting table in one dashboard. Each reports its native position:
committed Kafka offsets or processed table revisions.

**Rust · Apache Iceberg · Delta Lake · Apache Hudi · Apache Flink · Apache Spark · Apache Kafka · OpenTelemetry**

The service receives metadata from lakehouse readers and optionally polls Kafka brokers. It needs no table credentials, producer integration or application heartbeats. Run it in memory with Arrow and DataFusion, or connect
PostgreSQL to keep history across restarts.

[Field guide](https://transductive.github.io/lakecursor/) · [API Reference](https://transductive.github.io/lakecursor/docs/api/) · [Latest release](https://github.com/Transductive/lakecursor/releases/latest)

## A First Look

An Iceberg table adds 12 MB, compacts its files, then adds another 8 MB. A reader that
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
positions has been evicted, Lakecursor keeps the pointer and marks the distance unknown.

## Get Started

### Five readers on one Iceberg table

In an empty directory with Docker Compose, run

```sh
curl -fsSLO https://raw.githubusercontent.com/Transductive/lakecursor/main/compose.yaml
docker compose --profile smoke up
```

Compose pulls the public Linux images for AMD64 or ARM64. The [Compose file](compose.yaml) is the only file you need. The smoke profile runs Flink 2.0.2 and Spark 3.5.7 on the same Iceberg table.
Open [Datasets](http://127.0.0.1:7878/?page=datasets), select the printed `smoke.mixed_*` table and choose **Go live**.
Three Flink jobs and two Spark queries read Iceberg from RustFS. Watch one Flink job restore an earlier savepoint and catch up.

The jobs exit after both engines verify the result. The dashboard stays open until you press Ctrl+C.
Run `docker compose --profile smoke down` to remove the stack. For the service alone, run `docker compose up -d lakecursor`.

### Kafka and AutoMQ

Set a broker bootstrap address on the Lakecursor service to enable the optional read-only collector.

```sh
export LAKECURSOR_KAFKA_BOOTSTRAP_SERVERS=broker.example:9092
export LAKECURSOR_KAFKA_CLUSTER=production
docker compose up -d lakecursor
```

See [Kafka consumer groups](docs/kafka.md) for authentication, topic and group filters, offset semantics and the AutoMQ smoke. From a source checkout, `mise run smoke:kafka` creates and removes a disposable broker and Lakecursor instance.

### Kafka to Iceberg with AutoMQ Table Topics

From a checkout, run:

```sh
mise run smoke:table-topic
```

AutoMQ reads the order schema from Confluent Schema Registry and writes orders to an Iceberg table on RustFS through an Iceberg REST catalog. Watch one Kafka group on a regular topic, one on the table topic, and native Flink and Spark readers of the materialized table. The smoke verifies independent offset lag, two Iceberg snapshots, and 24 distinct rows consumed by each table reader. See [the table-topic smoke guide](docs/kafka.md#table-topic-smoke).

### Quick simulator

To explore Lakecursor with synthetic reports in a single container, run

```sh
docker run --rm -p 127.0.0.1:7879:7878 ghcr.io/transductive/lakecursor:v0.0.4 --demo
```

Open [the simulator](http://127.0.0.1:7879/?page=datasets) and use **Consumer** to locate a reader.

### Build from source

With Docker Compose, a Rust toolchain with a linker and [mise](https://mise.jdx.dev/), review the checkout's task definitions before trusting them.

```sh
git clone https://github.com/Transductive/lakecursor.git
cd lakecursor
mise trust
mise install
mise run smoke:mixed
```

This builds the three Lakecursor images locally. The [smoke guide](docs/testing.md) covers configuration, the Docker-only build and verification.

## Connect a Reader

Download the [Java 17 reader SDK](https://github.com/Transductive/lakecursor/releases/latest/download/lakecursor-sdk-v1.tar.gz) or build it with `mise run sdk`.
Extract the archive and add the runtime JAR for your table format and engine.
The archive also includes Javadocs, the wire contract and example reports.
Lakecursor uses the v1 reader protocol.

### Choose the reader JAR

For a source build, match the engine line and table format below. Spark also needs a matching Scala binary version. The final `-<version>` is the Lakecursor release. Use one reader JAR per integration. Each bundles its shared reporting code and uses the connector your job already provides.

The `x` in source directories such as `v4.1.x` means the wrapper code is shared across patches. Check the [tested versions](#features-and-scope) for each connector. The JAR name omits the `.x`.

| Engine | Table | Artifact ID for source builds |
| --- | --- | --- |
| Flink 2.0 | Iceberg | `lakecursor-flink-iceberg-2.0` |
| Flink 2.1 | Iceberg | `lakecursor-flink-iceberg-2.1` |
| Flink 2.2 | Iceberg | `lakecursor-flink-iceberg-2.2` |
| Flink 2.3 | Iceberg | `lakecursor-flink-iceberg-2.3` |
| Flink 2.0 | Hudi | `lakecursor-flink-hudi-2.0` |
| Flink 2.1 | Hudi | `lakecursor-flink-hudi-2.1` |
| Spark 3.5, Scala 2.12 | Iceberg | `lakecursor-spark-iceberg-3.5_2.12` |
| Spark 3.5, Scala 2.12 | Hudi | `lakecursor-spark-hudi-3.5_2.12` |
| Spark 4.1, Scala 2.13 | Iceberg | `lakecursor-spark-iceberg-4.1_2.13` |
| Spark 4.1, Scala 2.13 | Delta Lake | `lakecursor-spark-delta-4.1_2.13` |
| Spark 4.1, Scala 2.13 | Hudi | `lakecursor-spark-hudi-4.1_2.13` |

For Hudi 1.2.1 use Spark 4.1.1 because its bundled Jackson Scala module requires Databind 2.20.x.

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix.

For gRPC, add `lakecursor-grpc-<version>.jar` from the same SDK build as the reader so the plugin recognizes all report fields. Use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With the optional JAR, HTTP(S) starts with JSON and uses binary Protobuf for later reports when the server advertises `application/protobuf` in `Accept-Post`. The URL and TLS settings stay the same. An HTTP 415 response switches the sender back to JSON for that registration.
The server limits each report to 1 MiB by default. Set `LAKECURSOR_MAX_REPORT_BYTES` to adjust this independently of the storage budget.

### Iceberg on Apache Flink

Wrap an existing streaming Iceberg source before passing it to `env.fromSource`.
Keep the original source UID when restoring from a savepoint.

```java
import io.transductive.lakecursor.LakecursorIceberg;

var source = LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-audit");
```

The coordinator derives the table and branch from Iceberg. It reports split assignments and consecutive completed plans.
Iceberg owns the checkpoint format. See the [Flink guide](apache-flink/apache-iceberg/v2.0.x/README.md)
for parallelism, restore behavior and connector compatibility.

### Iceberg on Apache Spark

Wrap Spark's configured reader just before `load`. Use a single incremental source on the main branch. The returned DataFrame and query belong to Spark.

```java
import io.transductive.lakecursor.LakecursorSpark;

String name = "orders-rollup";
var orders = LakecursorSpark.watch(
        spark.readStream().format("iceberg"), "lakecursor", name)
        .load("prod.sales.orders");

var query = orders.writeStream().queryName(name)
        .format("parquet").option("path", outputPath)
        .option("checkpointLocation", checkpointPath).start();
query.awaitTermination();
```

A partial batch shows its file position while processing lag stays at the last
completed snapshot. See the [Spark 3.5](apache-spark/apache-iceberg/v3.5.x/README.md)
and [Spark 4.1](apache-spark/apache-iceberg/v4.1.x/README.md) guides for setup and checkpoint reporting.

### Delta Lake on Apache Spark

Use the [Spark 4.1 reader](apache-spark/delta-lake/v4.1.x/README.md) and server from Lakecursor v0.0.4 or later. Enable change data feed on the table before writing the changes you want to track.

```java
import io.transductive.lakecursor.LakecursorDeltaSpark;

var reader = spark.readStream().format("delta").option("readChangeFeed", "true");
var orders = LakecursorDeltaSpark.watch(reader, "lakecursor", "orders-rollup").load(path);
```

Use the same query name on the writer. Lakecursor tracks fully consumed Delta versions using Spark's source offsets. The original DataFrame retains `_commit_version` and the other change columns. Checkpoint reporting is opt-in.

### Apache Hudi

For a Hudi table at version 8 or later, start with the Spark listener for [3.5](apache-spark/apache-hudi/v3.5.x/README.md) or [4.1](apache-spark/apache-hudi/v4.1.x/README.md)
or the [Flink Source V2 wrapper](apache-flink/apache-hudi/v2.0.x/README.md). Both use completed write
instants. A Spark batch reports rows and duration when available. Flink advances
after the workers acknowledge the splits. The dashboard can show the distance
in instants even when byte counts are unknown.

## Features and Scope

| Component | Current support |
| --- | --- |
| [Revision graph](docs/readers.md) | Branches, tags, forks, compaction and confirmed expiration |
| [Iceberg on Flink 2.0](apache-flink/apache-iceberg/v2.0.x/README.md) | Flink 2.0.2, Iceberg 1.11.0, streaming sources |
| [Iceberg on Flink 2.1](apache-flink/apache-iceberg/v2.1.x/README.md) | Flink 2.1.3, Iceberg 1.11.0, streaming sources |
| [Iceberg on Flink 2.2](apache-flink/apache-iceberg/v2.2.x/README.md) | Flink 2.2.2, Iceberg 1.12.0, streaming sources |
| [Iceberg on Flink 2.3](apache-flink/apache-iceberg/v2.3.x/README.md) | Flink 2.3.1, Iceberg 1.12.0, streaming sources |
| [Iceberg on Spark](apache-spark/apache-iceberg/v3.5.x/README.md) | Spark 3.5.7, Scala 2.12, Iceberg 1.10.2, single-source micro-batches on main |
| [Hudi on Spark](apache-spark/apache-hudi/v3.5.x/README.md) | Hudi 1.2.1, Spark 3.5.7, single-source micro-batches |
| [Iceberg on Spark 4.1](apache-spark/apache-iceberg/v4.1.x/README.md) | Spark 4.1.4, Scala 2.13, Iceberg 1.12.0, single-source micro-batches on main |
| [Delta Lake on Spark 4.1](apache-spark/delta-lake/v4.1.x/README.md) | Spark 4.1.4, Scala 2.13.17, Delta Lake 4.5.0, single-source change feed |
| [Hudi on Spark 4.1](apache-spark/apache-hudi/v4.1.x/README.md) | Spark 4.1.1, Scala 2.13, Hudi 1.2.1, single-source micro-batches |
| [Hudi on Flink 2.0](apache-flink/apache-hudi/v2.0.x/README.md) | Hudi 1.2.1, Flink 2.0.2, streaming Source V2 |
| [Hudi on Flink 2.1](apache-flink/apache-hudi/v2.1.x/README.md) | Hudi 1.2.1, Flink 2.1.3, streaming Source V2 |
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

## Develop with Lakecursor

Run `mise tasks` for the full list. Docker provides Maven. Tasks that use `cargo xtask` require a Rust toolchain and linker.

| Task | What it does |
| --- | --- |
| `mise run build:images` | Build the server and both pipeline images from source |
| `mise run demo` / `mise run up` | Start the isolated simulator on 7879 or the server on 7878 |
| `mise run smoke:flink` / `mise run smoke:spark` | Run the Iceberg reader suites against the local server |
| `mise run smoke:hudi-flink` / `mise run smoke:hudi-spark` | Write and consume Hudi tables |
| `mise run smoke:flink-2.1` / `mise run smoke:hudi-flink-2.1` | Exercise both Flink 2.1 readers |
| `mise run smoke:flink-2.2` / `mise run smoke:flink-2.3` | Exercise Iceberg on Flink 2.2 or 2.3 |
| `mise run smoke:delta-spark-4.1` | Verify Delta change versions and native checkpoint restarts |
| `mise run smoke:spark-4.1` / `mise run smoke:hudi-spark-4.1` | Exercise Iceberg and Hudi on Spark 4.1 |
| `mise run smoke:upsert` | [Verify open-lake-upsert](docs/testing.md) across a restart |
| `mise run smoke:catchup` / `mise run smoke:mixed` | Watch a 100-snapshot backlog or five readers on a shared table |
| `mise run stop` | Stop the two local services and preserve volumes |
| `mise run example` / `mise run example:catchup` | Send sample reports to the local server and advance the reader |
| `mise run bench 10000` | Measure storage and process memory in a disposable instance |
| `mise run test:postgres` | Run Clippy and Rust tests, including disposable PostgreSQL |
| `mise run check` | Check workflows, versions, Rust, storage, Java, Javadocs and guide links |
| `mise run site:serve` | Serve the local guide at port 8788 |
| `mise run package` | Create the SDK, site, Linux amd64 image and checksums in `dist/` without publishing |

Mise delegates multi-step automation to [cargo xtask](xtask/src/main.rs). Run `mise run test:xtask` to check the task runner.

The mixed smoke starts its own local service. For the individual connector tests, start the service with `mise run up`. They send test reports to the selected deployment. Use an isolated instance. CI runs each reader suite, the mixed Iceberg test and both AutoMQ scenarios separately from `check`. See [testing](docs/testing.md) for the scenarios.

Basic Auth is optional and configured through deployment. Set `LAKECURSOR_BASIC_USER` and either `LAKECURSOR_BASIC_PASSWORD_FILE` or `LAKECURSOR_BASIC_PASSWORD` on the server and reporters. Keep the default open deployment on loopback. Use a TLS gateway for remote access. The demo simulates reporters. The [Flink source wrapper](apache-flink/apache-iceberg/v2.0.x/README.md) observes streaming Iceberg plans and split acknowledgements on the coordinator. It preserves native Iceberg checkpoint state. Removing the wrapper and JAR stops reporting and leaves the source restorable with the same UID.

For persistent storage, use one server per database. SQLite takes an exclusive lock and PostgreSQL uses a session advisory lock. Startup loads the last saved state and replays subsequent reports. Back up all five tables together. There is no multi-replica coordination. Restart the service after a database write failure to rebuild its view.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
# Use a separate empty, disposable database for each PostgreSQL test URL.
# Set LAKECURSOR_TEST_POSTGRES, LAKECURSOR_TEST_CAP_POSTGRES,
# LAKECURSOR_TEST_UI_POSTGRES and LAKECURSOR_TEST_ATOMIC_POSTGRES.
cargo test --locked -- --include-ignored
```

The [Actions workflows](.github/workflows) verify the server, all reader builds
and the static documentation. Version tags publish the tested multi-platform images, SDK, field guide and checksums as GitHub Releases, then deploy the guide to GitHub Pages.

## Project information

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md) · [MIT license](LICENSE) · [Third-party notices](NOTICE)
