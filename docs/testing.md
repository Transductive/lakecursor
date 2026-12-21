# Integration and capacity checks

## Local release checks

From the checkout, run `mise run check` with Python 3.11+ and Docker Compose. This checks versions, workflows and services, runs Rust tests against disposable storage, packages all readers and verifies the field guide. The PostgreSQL container has no exposed ports and uses no existing database. Use `mise run package` to build a local release candidate without publishing.

To follow the five separate CI smoke scenarios locally, start an isolated server first. These jobs write test reports. The local tasks use HTTP by default. The hosted mixed run also tests the optional gRPC transport.

```sh
mise run up
mise run smoke:flink
mise run smoke:spark
mise run smoke:hudi-flink
mise run smoke:hudi-spark
mise run smoke:mixed
mise run stop
```

## Five readers on one Iceberg table

Start an updated Lakewatch server with `docker compose up -d --build lakewatch`. Run `docker compose run --rm mixed-smoke`. Select the printed `smoke.mixed_*` dataset and choose **Go live**. The test creates a disposable local Hadoop catalog and shares the table directory between two JVMs. It uses real Iceberg files and source connectors. The two engines stay on separate classpaths.

- Three Flink MiniCluster jobs use one, two and three workers. Two Spark Structured Streaming queries admit two and six files per trigger. The audit readers omit checkpoint reports. The Spark audit query still uses a native checkpoint directory.
- Once all five readers finish snapshot one, the test saves the two-worker Flink job, lets it advance through at least snapshot five and restores the earlier savepoint. It verifies that the position moves backward and that observed lag matches the snapshot chain during catch-up.
- The run checks at least three distinct simultaneous positions, checks the final head and checkpoint pointers, and verifies both Spark outputs contain every distinct row. Six files and twelve rows are added per snapshot. LAKEWATCH_MIXED_SNAPSHOTS accepts 7 to 40, default 10. At the default the test took about 82 seconds with warm Maven caches. The dashboard retains the last reports after the jobs stop.

Use `docker compose run --rm spark-smoke` for the listener removal and maintenance tests. A second disposable Iceberg table gets a real [data file rewrite](https://iceberg.apache.org/docs/1.10.2/spark-procedures/), a [branch append](https://iceberg.apache.org/docs/1.10.2/spark-writes/), a tag and an expired root snapshot. The test explicitly submits the observed catalog facts and test reader positions. The production Spark listener follows one incremental main-branch query. It does not manage tables or poll for expiration. The server test in [lineage_stress.rs](../tests/lineage_stress.rs) covers 32 branches, 2,048 synthetic revisions, 512 rewrites, 512 expirations, duplicate retries and pointer rollbacks.

## Hudi reader checks

Start the main service, then run `docker compose run --rm hudi-spark-smoke`. The [Spark test](../hudi-spark/README.md) uses a local copy-on-write table and a single Spark checkpoint across runs with the listener absent, attached and removed. The output should contain 24 distinct rows. Set `LAKEWATCH_SPARK_CHECKPOINTS=false` to omit the recovery pointer while continuing to use the Spark checkpoint.

Run `docker compose run --rm hudi-flink-smoke` to start a separate [Flink MiniCluster test](../hudi-flink/README.md). The Hudi Source V2 enumerator and two workers read deterministic splits and records against a local timeline. The test checks that both processing and checkpoint lag fall from one instant to zero. A second MiniCluster test writes two distinct rows with the Hudi Flink sink, reads the resulting Parquet through the wrapped native source and verifies both positions against the active timeline.

## Memory benchmark

One local Docker Desktop run, Linux release build, 24 logical CPUs, 31 GiB Docker limit, default 50 MB storage budget, PostgreSQL 17. The [script](../tools/reader_bench.py) seeds 100 shared snapshots and issues two events per reader, one processing completion with engine-specific detail and one checkpoint. Half the readers report three Flink workers and half report a Spark micro-batch. Events arrive sequentially through the real HTTP server.

| Readers | Reports | Arrow buffers MB | Memory backend RSS MiB | PostgreSQL relations MB | PostgreSQL backend RSS MiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0 | 0 | 18.0 | 0.10 | 19.5 |
| 1,000 | 2,100 | 0.27 | 21.5 | 0.57 | 23.7 |
| 5,000 | 10,100 | 1.29 | 74.4 | 1.71 | 35.2 |
| 10,000 | 20,100 | 2.57 | 90.6 | 3.17 | 57.7 |

RSS measures the Lakewatch process immediately after each full overview request. It includes mapped code, allocator state, reader positions and temporary query allocations. The PostgreSQL column excludes the separate database process. The PostgreSQL container showed about 42 MiB in Docker stats after the benchmark. Docker container memory accounting differs from process RSS. The 50 MB budget applies to retained Arrow buffers or database allocation. More readers, histories, dashboard requests and concurrent queries can increase total memory use.

The last full overview took 101 ms in memory mode and 105 ms with PostgreSQL, including loopback transfer and Python JSON decoding. These are individual samples. The benchmark includes a storage query after each sample, which can warm DataFusion and affect subsequent RSS. It does not measure concurrent dashboard traffic, steady state, peak RSS or an upper bound.

### Reproduce on a disposable instance

Build `lakewatch:local` first. The benchmark requires an empty isolated server. Run these commands in a POSIX shell in the project root.

```sh
docker run -d --name lw-capacity --network none lakewatch:local
docker run --rm --pid=container:lw-capacity --network=container:lw-capacity \
  -v "$PWD/tools:/tools:ro" python:3.13-alpine python /tools/reader_bench.py --readers 10000
docker stop lw-capacity
docker rm lw-capacity
```

To measure PostgreSQL, repeat with a new Lakewatch container on a private Docker network with a disposable PostgreSQL server. Set LAKEWATCH_DATABASE_URL to the empty test database and give the Python sidecar the new server's PID and network namespaces. The script reads Linux /proc/1/status and refuses a non-Lakewatch PID 1 or a nonempty report log.
