# Your First Reader

## Run with Docker Compose

In an empty directory, download [compose.yaml](../compose.yaml) and start the smoke profile.

```sh
curl -fsSLO https://raw.githubusercontent.com/Transductive/lakecursor/main/compose.yaml
docker compose --profile smoke up
```

Docker pulls Linux images for AMD64 or ARM64 from public registries. Open [Datasets](http://127.0.0.1:7878/?page=datasets), select `smoke.mixed_*` and choose **Go live**. Three Flink jobs and two Spark queries read the same Iceberg table. Watch one Flink job restore an earlier savepoint and catch up. The two pipelines finish automatically. The server keeps their positions in memory while it runs. Press Ctrl+C, then run `docker compose --profile smoke down` to remove the containers.

To fetch the images ahead of time, run `docker compose --profile smoke pull`.

[Streaming Cursors](streaming-cursors.md) explains why a reader's processing
position and its recovery position can move independently.

## Use Synthetic Reports

The single-container simulator generates reports without a broker or a table.

```sh
docker run --rm -p 127.0.0.1:7879:7878 ghcr.io/transductive/lakecursor:v0.0.4 --demo
```

Open [the simulator](http://127.0.0.1:7879/?page=datasets) to inspect the synthetic readers.

## Connect a Reader

From the directory containing `compose.yaml`, start the service with `docker compose up -d lakecursor`. Download the [Java 17 reader SDK](https://github.com/Transductive/lakecursor/releases/latest/download/lakecursor-sdk-v1.tar.gz) and [match the JAR](https://transductive.github.io/lakecursor/docs/development/#reader-compatibility) to your table format, engine and Scala binary version. Your job supplies the connector.

For a Flink Iceberg source, wrap it before calling `env.fromSource` and keep its existing UID.

```java
var source = LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-audit");
```

For a Spark Delta Lake change feed, wrap the configured reader and use the same query name on the writer.

```java
var reader = spark.readStream().format("delta").option("readChangeFeed", "true");
var orders = LakecursorDeltaSpark.watch(reader, "lakecursor", "orders-rollup").load(path);
```

Here `lakecursor` resolves to `http://lakecursor:7878/` on the Compose network. Use `http://127.0.0.1:7878/` from the host. The adapters leave native checkpoints intact. Reporting uses HTTP(S) by default, with optional [Protobuf and gRPC](../proto/SDK-v1.md).

## Observe Kafka and a Mirrored Iceberg Table

For a Kafka-compatible broker, configure the optional [Kafka collector](kafka.md). From a source checkout, the Table Topic smoke starts one Lakecursor service, AutoMQ, Confluent Schema Registry, an Iceberg REST catalog and RustFS. Kafka groups and direct table readers appear together in Consumers.

```sh
mise run smoke:table-topic
```

## Build from a Checkout

The remaining examples use the repository root. With Docker Compose, a Rust toolchain with a linker and mise installed, review the checkout's `mise.toml` and run

```sh
mise trust
mise install
mise run up
mise run demo
```

Use `mise run stop` to stop both services and keep volumes. For the equivalent Docker-only start, run

```sh
docker compose -f compose.tools.yaml --profile demo up -d --build
```

| Service | Dashboard and HTTP | gRPC | Storage |
| --- | --- | --- | --- |
| Lakecursor | [127.0.0.1:7878](http://127.0.0.1:7878/) | 127.0.0.1:50051 | Arrow + DataFusion by default |
| Demo | [127.0.0.1:7879](http://127.0.0.1:7879/) | 127.0.0.1:50052 | Isolated Arrow + DataFusion |

Use `mise run up` to build and start only Lakecursor. Stop both with `docker compose -f compose.tools.yaml --profile demo down`.

**Memory storage is volatile.** With `LAKECURSOR_DATABASE_URL=memory`, reports, reader positions, totals and retry IDs reset when the process exits. Set a PostgreSQL URL for durability. Switching backends leaves existing databases untouched and starts a separate history.

For native development use a current Rust toolchain and C linker. Windows MSVC needs the Visual Studio C++ build tools and Windows SDK. Cargo supplies the protobuf compiler.

```sh
cargo run --locked
# Or run the simulator on the same default ports, ignoring the database URL
cargo run --locked -- --demo
```

| Option | Environment | Native default |
| --- | --- | --- |
| `--http` | `LAKECURSOR_HTTP` | `127.0.0.1:7878` |
| `--max-report-bytes` | `LAKECURSOR_MAX_REPORT_BYTES` | `1048576` |
| `--grpc` | `LAKECURSOR_GRPC` | `127.0.0.1:50051` |
| `--database-url` | `LAKECURSOR_DATABASE_URL` | `memory` |
| `--storage-budget-mb` | `LAKECURSOR_STORAGE_BUDGET_MB` | `50` |
| `--retention-days` | `LAKECURSOR_RETENTION_DAYS` | `7` |
| `--eviction-policy` | `LAKECURSOR_EVICTION_POLICY` | `OLDEST_FIRST` |

Compose reads `.env` from the project directory. Copy [the example](../.env.example) if you need a starting point. The native executable accepts environment variables and command-line flags directly.

For PostgreSQL, set `LAKECURSOR_DATABASE_URL` to a connection URL such as `postgres://user:password@host:5432/lakecursor`. Create the database first and grant the service permission to create and manage its own tables. Compose forwards this variable. A server running on the Docker Desktop host is reachable from the container at `host.docker.internal`.

## Watch Both Engines on One Table

Run `mise run smoke:mixed` to start Lakecursor and both pipeline containers against a temporary RustFS warehouse. Open the printed `smoke.mixed_*` dataset and choose **Go live**. Three Flink jobs and two Spark queries read the same Iceberg snapshots at different speeds. One Flink job restores an earlier savepoint before catching up. See [integration tests and memory measurements](testing.md) for the scenario, maintenance checks and a benchmark with 10,000 readers.

## Watch a Flink Reader

With Lakecursor running locally, run `docker compose -f compose.tools.yaml run --rm flink-smoke`. Open [Datasets](http://127.0.0.1:7878/?page=datasets), select a `smoke.iceberg_*` table and choose **Go live**. Two local MiniCluster jobs run in sequence, each for 30 seconds. The first runs without checkpointing and the second enables it. Each reads six splits per snapshot with three parallel Flink readers and a print sink. In **Consumers**, expand one reader to inspect its source workers. Use `LAKECURSOR_FLINK_MODE=rescale` to test a savepoint restore from three readers to two. For other lines use `mise run smoke:flink-2.1`, `mise run smoke:flink-2.2` or `mise run smoke:flink-2.3`. See the guides for [Flink 2.0](../apache-flink/apache-iceberg/v2.0.x/README.md), [Flink 2.1](../apache-flink/apache-iceberg/v2.1.x/README.md), [Flink 2.2](../apache-flink/apache-iceberg/v2.2.x/README.md) or [Flink 2.3](../apache-flink/apache-iceberg/v2.3.x/README.md) for the client contract, individual modes and runs up to 20 minutes.

## Watch a Spark Reader

The Spark Structured Streaming add-on for [3.5](../apache-spark/apache-iceberg/v3.5.x/README.md) or [4.1](../apache-spark/apache-iceberg/v4.1.x/README.md) observes a named Iceberg micro-batch query on the driver. Register it before starting the query and remove it without changing the query checkpoint. Run `mise run smoke:spark` or `mise run smoke:spark-4.1` against an updated Lakecursor server to exercise plain Spark, a monitored restore and a final restore after removal.

Spark may include `spark_batch` on `consumer.progress` and `consumer.processed`. It carries the runtime Spark version (`engine_version`), batch ID, ending revision, exclusive file position and optional added-file count, input rows, trigger duration and row rates. Partial batches leave lag at the last completed snapshot. The reader detail and graph inspector only show engine-specific sections when the corresponding data exists.

## Follow a Delta Lake Change Feed

On [Spark 4.1](../apache-spark/delta-lake/v4.1.x/README.md), configure `readChangeFeed=true` and call `LakecursorDeltaSpark.watch(reader, endpoint, queryName).load(path)`. Give the writer the same name. Run `mise run smoke:delta-spark-4.1` to see `spark-delta` follow commits through an update and delete.

## Follow Hudi Readers

Select **analytics.clickstream** in the demo on port 7879. This simulated Hudi table shows Flink and Spark at different points on one timeline. The demo supplies illustrative sizes. Real Hudi readers can report a distance in instants with unknown byte lag.

With the main server on port 7878, run the two smoke tests separately. Each creates a disposable test table.

```sh
docker compose -f compose.tools.yaml run --rm hudi-spark-smoke
docker compose -f compose.tools.yaml run --rm hudi-flink-smoke
```

See Hudi on [Spark 3.5](../apache-spark/apache-hudi/v3.5.x/README.md) or [Spark 4.1.1](../apache-spark/apache-hudi/v4.1.x/README.md) for the query listener and Hudi on [Flink 2.0](../apache-flink/apache-hudi/v2.0.x/README.md) or [Flink 2.1](../apache-flink/apache-hudi/v2.1.x/README.md) for the Source V2 wrapper and file-backed MiniCluster tests.

## Send Two Reports

After starting the main service with `mise run up`, run the example against the default local endpoint on port 7878. It sends one observation and one processed position for `sales.orders`.

```sh
mise run example
```

Open the dashboard and select **orders-rollup**. The reader is one revision, 1.25 MB and 200 records behind the observed head. Run `mise run example:catchup` to advance the reader to revision `92841`. Select **Connect** in the UI for copyable JSON examples.
