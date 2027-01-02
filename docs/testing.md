# Integration and capacity checks

## Browser performance

Run `mise run bench:browser` manually from the checkout with Docker and the
Rust build tools installed. The default run measures 60 seconds per view. Use
`mise run bench:browser 300` for a five-minute check or `mise run bench:browser 1800`
for a 30-minute soak. The runner accepts 10–3,600 seconds.
This task is outside CI. It builds the current service and a pinned
Playwright Chromium image. Two temporary containers share isolated loopback,
publish no ports and use no existing database. The first build downloads
dependencies and the browser image.

The fixture posts synthetic Kafka reports to the real service. A single
1440 × 900 tab follows one of seven moving groups on a 100-partition topic
in Queues and then in History with a rolling 100-poll window. Both views
use the same budgets. After warming up, the runner samples the
renderer about four times a second and prints JSON. It also checks group
identity, movement, partition filtering, keyboard movement, fitting, resetting,
expansion, switching to Iceberg and a retired cluster link. A failed assertion or exceeded budget returns a nonzero exit.

| Measurement | Manual regression budget |
| --- | ---: |
| Peak renderer RSS including shared pages | 256 MiB |
| Peak private dirty renderer memory | 96 MiB |
| Private dirty renderer memory after final collection | 50 MiB |
| Peak sampled JS heap / retained after GC | 64 / 32 MiB |
| Post-GC growth in heap / DOM nodes | 8 MiB / 1,000 nodes |
| Main thread busy time | 25% |
| Browser network traffic after warm-up | 100 KiB/s |
| 95th percentile wait for the next animation frame | 100 ms |

Compare runs of equal duration on the same host. The Linux process counters
sum the tab's renderer processes and exclude the browser and GPU processes.
Private dirty memory counts modified pages private to those renderers.
Heap and DOM growth compare samples after forced collection at the beginning
and end. During longer runs, the runner also collects garbage every five
minutes and logs retained private memory, JS heap and DOM nodes. Compare
these samples with the final values to spot continued growth.

Puppeteer runs the pinned headless shell with its network recorder disabled.
Only the byte counter subscribes to network events, with a 1 KiB buffer cap.
This keeps the driver from retaining copies of every graph response. Earlier
Playwright runs included that overhead, so establish a fresh baseline.

Main thread busy time uses Chromium task duration divided by wall
time. Traffic counts encoded responses received by the page, excluding the
fixture writer. Frame wait measures scheduling delay in the page. These
budgets are starting points for this workload and hardware can affect timings.

## Local release checks

Install Docker Compose, Rust and a linker, then run `mise run check` from the checkout. This checks versions, workflows and services, runs Rust tests against disposable storage, packages all readers and verifies the field guide. The PostgreSQL container has no exposed ports and uses no existing database. Use `mise run package` to build a local release candidate without publishing.

The default Flink tests run on 2.0.2. The `-2.1` tasks run on 2.1.3. Both lines use Iceberg 1.11.0. The Iceberg-only `-2.2` and `-2.3` tasks run on Flink 2.2.2 and 2.3.1 with Iceberg 1.12.0. To follow the CI smoke scenarios locally, start an isolated server first. These jobs write test reports. The local tasks use HTTP by default. The hosted mixed run also tests the optional gRPC transport.

```sh
mise run up
mise run smoke:flink
mise run smoke:flink-2.1
mise run smoke:flink-2.2
mise run smoke:flink-2.3
mise run smoke:spark
mise run smoke:spark-4.1
mise run smoke:delta-spark-4.1
mise run smoke:hudi-flink
mise run smoke:hudi-flink-2.1
mise run smoke:hudi-spark
mise run smoke:hudi-spark-4.1
mise run smoke:mixed
mise run stop
```

## Delta Lake change feed

Run `mise run smoke:delta-spark-4.1` against the local server. The [Spark 4.1 test](../apache-spark/delta-lake/v4.1.x/README.md) compares emitted `_commit_version` values with observed micro-batches, including a partial initial snapshot and a restart with the listener removed. Set `LAKECURSOR_SPARK_CHECKPOINTS=false` to exercise processing-only reports.

## Spark 4.1 with open-lake-upsert

This optional local test needs the `open-lake-upsert` checkout and its Spark 4.1.4 runtime image. The example assumes sibling repositories. Set `OPEN_LAKE_UPSERT_DIR` to the absolute checkout path and `LAKECURSOR_UPSERT_IMAGE` to a different local image tag if needed.

```sh
docker build -f ../open-lake-upsert/apache-spark/streaming-upsert/Dockerfile -t open-lake-upsert:4.1.4 ../open-lake-upsert
mise run up
mise run smoke:upsert
mise run stop
```

The task packages the Iceberg reader, then compiles the sidecar's Scala sources against that JAR inside its Spark image. The image's prebuilt application includes an older reader, so the test excludes that application JAR and verifies where Spark loaded the listener. Neither checkout needs a local Spark installation.

The test runs the sidecar's `Main` twice on a local Iceberg warehouse. The first merge keeps the newest of two rows for key 1 and inserts key 2. After a Spark restart, the next merge updates key 1 and inserts key 3. Both runs must preserve the query checkpoint and report the input table's snapshot, batch ID and zero processing and checkpoint lag to the server. The warehouse disappears with the test container. The reader remains visible in Lakecursor.

## Kafka consumer groups on AutoMQ

Run `mise run smoke:kafka` from the source checkout. It uses a separate Docker Compose project with AutoMQ, RustFS and one Lakecursor server. Real Kafka producers and consumers establish offsets, including two independently progressing consumer groups and a live member assignment. The task verifies the dashboard and API and removes the stack on completion. See [Kafka consumer groups](kafka.md) for configuration.

## Kafka and Iceberg readers on an AutoMQ Table Topic

Run `mise run smoke:table-topic` from a checkout, or `mise run smoke:table-topic:published` to pull the published Lakecursor images. The [table-topic Compose overlay](https://github.com/Transductive/lakecursor/blob/main/compose.table-topic.yaml) adds Confluent Schema Registry and the Apache Iceberg REST fixture to the Kafka/RustFS smoke.

The test publishes actual schema-encoded Kafka records. AutoMQ materializes the registered schema and records as Iceberg snapshots. A regular Kafka consumer and a table-topic Kafka consumer retain independent committed offsets while Flink and Spark incrementally read the two real snapshots from the resulting Iceberg location. The test checks both consumer lag values, snapshot advancement, distinct order content and the combined UI. The temporary project is removed on exit.

## Five readers on one Iceberg table

In an empty directory, run these commands to pull the Lakecursor images from GHCR and start both pipelines.

```sh
curl -fsSLO https://raw.githubusercontent.com/Transductive/lakecursor/main/compose.yaml
docker compose --profile smoke up
```

Compose downloads the images automatically. You can also run `docker compose --profile smoke pull` first. Open [Datasets](http://127.0.0.1:7878/?page=datasets), select the printed `smoke.mixed_*` dataset and choose **Go live**.

| Image | Role |
| --- | --- |
| `ghcr.io/transductive/lakecursor` | Rust service and UI. Only receives metadata over the Compose network. |
| `ghcr.io/transductive/lakecursor-flink-2.0.2` | Creates a fresh bucket and Iceberg table, appends synthetic rows and runs three readers. |
| `ghcr.io/transductive/lakecursor-spark-3.5.7` | Runs two streaming queries on the same table and checks their output. |
| `rustfs/rustfs` | Serves Iceberg data, manifests and table metadata over the S3 API on a private network. |

Both pipeline images include Java 17 and their own connector dependencies. Maven runs only during the build. The pipelines share temporary scratch space for the SQLite JDBC catalog, coordination files, checkpoints and output. The server has no warehouse mount or S3 credentials. The fixed test keys are only for this private, disposable store.

Run `docker compose --profile smoke ps -a` in a second terminal. Both pipelines should exit with code 0. The server and RustFS stay up until you press Ctrl+C. Use `docker compose --profile smoke down` to remove the stack. To run just the service, use `docker compose up -d lakecursor`.

From a checkout, `mise run smoke:mixed` builds the local images with Flink 2.0.2, checks both exit codes, stops RustFS and leaves Lakecursor running. The Docker-only source build is `docker compose -f compose.yaml -f compose.build.yaml --profile smoke up --build`. The individual connector tests below also require the checkout.

- Three Flink MiniCluster jobs use one, two and three workers. Two Spark Structured Streaming queries admit two and six files per trigger. The audit readers omit checkpoint reports. The Spark audit query still uses a native checkpoint directory.
- Once all five readers finish snapshot one, the test saves the two-worker Flink job, lets it advance through at least snapshot five and restores the earlier savepoint. It verifies that the position moves backward and that observed lag matches the snapshot chain during catch-up.
- The run checks at least three distinct simultaneous positions, checks the final head and checkpoint pointers, and verifies both Spark outputs contain every distinct row. Six files and twelve rows are added per snapshot. Set `LAKECURSOR_MIXED_SNAPSHOTS` to a value from 7 to 40. The default is 10. The dashboard retains the last reports after the jobs stop.

Use `docker compose -f compose.tools.yaml run --rm spark-smoke` for the listener removal and maintenance tests. A second disposable Iceberg table gets a real [data file rewrite](https://iceberg.apache.org/docs/1.10.2/spark-procedures/), a [branch append](https://iceberg.apache.org/docs/1.10.2/spark-writes/), a tag and an expired root snapshot. The test explicitly submits the observed catalog facts and test reader positions. The production Spark listener follows one incremental main-branch query. It does not manage tables or poll for expiration. The server test in [lineage_stress.rs](../tests/lineage_stress.rs) covers 32 branches, 2,048 synthetic revisions, 512 rewrites, 512 expirations, duplicate retries and pointer rollbacks.

## Hudi reader checks

Start the main service, then run `docker compose -f compose.tools.yaml run --rm hudi-spark-smoke`. The [Spark test](../apache-spark/apache-hudi/v3.5.x/README.md) uses a local copy-on-write table and a single Spark checkpoint across runs with the listener absent, attached and removed. The output should contain 24 distinct rows. Set `LAKECURSOR_SPARK_CHECKPOINTS=false` to omit the recovery pointer while continuing to use the Spark checkpoint.

Run `docker compose -f compose.tools.yaml run --rm hudi-flink-smoke` to start a separate [Flink MiniCluster test](../apache-flink/apache-hudi/v2.0.x/README.md). The Hudi Source V2 enumerator and two workers read deterministic splits and records against a local timeline. The test checks that both processing and checkpoint lag fall from one instant to zero. A second MiniCluster test writes two distinct rows with the Hudi Flink sink, reads the resulting Parquet through the wrapped native source and verifies both positions against the active timeline. After removing the wrapper, the same job restores a native savepoint and reads the next two rows.

## Memory benchmark

One local Docker Desktop run, Linux release build, 24 logical CPUs, 31 GiB Docker limit, default 50 MB storage budget, PostgreSQL 17. The [benchmark](../xtask/src/smoke.rs) seeds 100 shared snapshots and issues two events per reader, one processing completion with engine-specific detail and one checkpoint. Half the readers report three Flink workers and half report a Spark micro-batch. Events arrive sequentially through the real HTTP server.

| Readers | Reports | Arrow buffers MB | Memory backend RSS MiB | PostgreSQL relations MB | PostgreSQL backend RSS MiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 0 | 18.0 | 0.10 | 19.5 |
| 1,000 | 2,100 | 0.27 | 21.5 | 0.57 | 23.7 |
| 5,000 | 10,100 | 1.29 | 74.4 | 1.71 | 35.2 |
| 10,000 | 20,100 | 2.57 | 90.6 | 3.17 | 57.7 |

RSS measures the Lakecursor process immediately after each full overview request. It includes mapped code, allocator state, reader positions and temporary query allocations. The PostgreSQL column excludes the separate database process. The PostgreSQL container showed about 42 MiB in Docker stats after the benchmark. Docker container memory accounting differs from process RSS. The 50 MB budget applies to retained Arrow buffers or database allocation. More readers, histories, dashboard requests and concurrent queries can increase total memory use.

The last full overview took 101 ms in memory mode and 105 ms with PostgreSQL, including loopback transfer and Python JSON decoding. These are individual samples. The benchmark includes a storage query after each sample, which can warm DataFusion and affect subsequent RSS. It does not measure concurrent dashboard traffic, steady state, peak RSS or an upper bound.

### Reproduce on a disposable instance

Run the same workload with the Rust benchmark client. The optional first argument sets the reader count. Each invocation starts its own empty server on an isolated Docker network, samples the server process in its Linux container and removes the containers on completion.

```sh
mise run bench 10000
mise run bench 10000 postgres
```

Compare results using the same client and machine.

For release comparisons, build the new server image and run the same benchmark against each image with the same reader count and backend. Set LAKECURSOR_BENCH_IMAGE to the selected local or published image and invoke the cargo xtask bench command directly. Its CSV includes per-interval ingestion p50/p95, report allocation, process RSS and overview latency. The benchmark runs on disposable containers.
