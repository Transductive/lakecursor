# Lakecursor for Spark Structured Streaming

This driver listener targets Java 17, Spark 3.5.7, Scala 2.12 and Iceberg 1.10.2. Use one named micro-batch query with one incremental Iceberg source on the main branch. The query and listener must use the same catalog table. An optional dataset alias lets other engines report the same table under the same Lakecursor name.

## Attach to an existing stream

Build with `mvn package` in this directory and include `target/lakecursor-spark-iceberg-3.5_2.12-0.0.2.jar` with `--jars`. The application supplies Spark and `iceberg-spark-runtime-3.5_2.12`. Upgrade the Lakecursor server before deploying clients that send `spark_batch`.

Configure Spark's native `DataStreamReader` as usual. Wrap it before `load` and use the same unique name on the writer. Lakecursor calls Spark's `load` once, gets the session from the returned DataFrame and returns that exact DataFrame. Apply filters or projections normally. Spark starts the query and owns the checkpoint.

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

Use a catalog identifier in `load`. The short form uses this identifier as the dataset. For paths or nonstandard names, supply an explicit public alias. The short form reports processing only. For a shared dataset label and a durable checkpoint, use

```java
var orders = LakecursorSpark.watch(
        spark.readStream().format("iceberg"), "lakecursor", name, "sales.orders", true)
        .load("prod.sales.orders");
```

Each handle is for one load and one named query run. It detaches on termination and drains pending reports in the background. If the query might never start, keep the handle returned by `watch` and close it when abandoning the stream. Closing it leaves Spark running. Use the existing `watch(spark, config)` overload for an independently managed listener across multiple runs, then call `close()` yourself.

## How positions work

- The [Spark listener](https://spark.apache.org/docs/3.5.7/api/java/org/apache/spark/sql/streaming/StreamingQueryListener.html) receives completed micro-batches. Repeated offsets and idle callbacks send no reports. Each query start creates a fresh run.
- [Iceberg's incremental offset](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.2/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/source/SparkMicroBatchStream.java#L335-L434) identifies a snapshot and an exclusive file position. File 1 of 3 reports progress. File 3 of 3 confirms completion. A batch can stop at position zero in the next snapshot. In that case the listener checks ancestry and the starting offset before crediting the preceding append.
- Spark can omit the latest source offset under rate limiting. A background thread refreshes the table metadata once per advancing batch. It reports a changed head and up to 100 parent-linked snapshots. This adds metadata I/O. It performs no extra data scan. Gaps in the observed history can leave lag unknown.
- Input rows, trigger duration and rates describe the whole micro-batch. File position applies to its ending snapshot. Missing measurements are omitted. The driver sends no rows, file paths, query plans or raw offset JSON.
- With checkpoint reporting enabled, Lakecursor reports the last fully processed snapshot covered by a successful [Spark micro-batch commit](https://github.com/apache/spark/blob/v3.5.7/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/MicroBatchExecution.scala#L724-L733). The application is responsible for durable storage. The report makes no assertion about external sink side effects.
- The listener checks the Spark 3.5 Iceberg source description and version 1 offset format. Other sources, multi-source queries, unknown formats and full-table offsets are skipped. Delivery is best effort through a bounded queue of 128 batches with one transport retry per event. Failed metadata reads or network requests can drop observations.

## Smoke test

Run `docker compose -f compose.tools.yaml up -d --build lakecursor` and then `docker compose -f compose.tools.yaml run --rm spark-smoke` from the project root. The smoke profile reports checkpoints by default. Set `LAKECURSOR_SPARK_CHECKPOINTS=false` to test processing alone. Both runs use Spark's own checkpoint directory.

For a standalone Maven test, run `mvn -Psmoke verify`. Add `"-Dlakecursor.url=http://127.0.0.1:7878"` to forward reports to a running Lakecursor instance. Use `"-Dlakecursor.checkpoints=false"` to suppress checkpoint reports.

The test writes Iceberg snapshots to a temporary Hadoop catalog and limits the stream to one file per batch. It starts with plain Spark, resumes with the listener and restores again after removing it. It verifies partial offsets, snapshot completions, 24 distinct output rows and zero callbacks after removal. Only the middle run appears in Lakecursor. The dashboard keeps the last observed head when the unmonitored job reads its final append.

## Deployment

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix. For gRPC, add `lakecursor-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With that JAR an HTTP(S) endpoint can also negotiate Protobuf bodies. Keep credentials out of the address. Set the following variables in the Spark driver environment.

- For Basic Auth set `LAKECURSOR_BASIC_USER` and either `LAKECURSOR_BASIC_PASSWORD_FILE` pointing to a mounted UTF-8 secret or `LAKECURSOR_BASIC_PASSWORD`. Leave all three unset for an open deployment. Credentials stay out of job configuration and checkpoints.
- For an HTTP forward proxy set `LAKECURSOR_PROXY_URL=http://proxy.example.org:3128`. This applies only to Lakecursor requests and uses CONNECT for gRPC and HTTPS destinations. The client does not follow redirects or implement proxy authentication. Omit this setting to use JVM networking defaults.
- Restrict the endpoint and credentials to trusted jobs. Use TLS outside isolated local networks.

Build the thin reader from the repository with the shared `java/` and `apache-spark/common/` sources present. For the optional shared transport, run `mvn -f java/grpc/pom.xml package` from the repository root and add the resulting JAR to the same classpath.
