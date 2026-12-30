# Apache Hudi on Spark Structured Streaming

Observe one incremental Hudi source from a Spark driver. Lakecursor reports the last completed write reached by each successful micro-batch, alongside the newest completed write on the table.

## Connect a reader

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix. For gRPC, add `lakecursor-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With that JAR an HTTP(S) endpoint can also negotiate Protobuf bodies.

Build with `mvn package` in `apache-spark/apache-hudi/v3.5.x/` and pass `target/lakecursor-spark-hudi-3.5_2.12-0.0.2.jar` to Spark with `--jars`. The application supplies Java 17, Spark 3.5.7 for Scala 2.12 and Hudi 1.2.1 (`hudi-spark3.5-bundle_2.12`). The listener expects a single `HoodieStreamSourceV2` source using completion-time offsets on Hudi table version 8 or later.

Configure Spark's native `DataStreamReader` as usual. Wrap it before `load` and use the same unique name on the writer. Lakecursor calls Spark's `load` once, gets the session from the returned DataFrame and returns that exact DataFrame. Apply filters or projections normally. Spark starts the query and owns the checkpoint.

```java
import io.transductive.lakecursor.LakecursorHudiSpark;

String name = "orders-rollup";
var orders = LakecursorHudiSpark.watch(
        spark.readStream().format("hudi"), "lakecursor", name)
        .load("s3a://warehouse/sales/orders");

var query = orders.writeStream().queryName(name)
        .format("parquet").option("path", outputPath)
        .option("checkpointLocation", checkpointPath).start();
query.awaitTermination();
```

Lakecursor keeps the path on the driver. It uses the database and table from Hudi metadata, or the table name if the database is absent. The short form reports processing only. For a shared dataset label and a durable checkpoint, use

```java
var orders = LakecursorHudiSpark.watch(
        spark.readStream().format("hudi"), "lakecursor", name, "sales.orders", true)
        .load("s3a://warehouse/sales/orders");
```

Each handle is for one load and one named query run. It detaches on termination and drains pending reports in the background. If the query might never start, keep the handle returned by `watch` and close it when abandoning the stream. Closing it leaves Spark running. Use the existing `watch(spark, config)` overload for an independently managed listener across multiple runs, then call `close()` yourself.

## Read the position

The driver checks Hudi's active timeline in a background worker when the source offset advances. Hudi's `offsetCommitTime` is a completion-time boundary. A cleaner operation can advance that boundary without adding a write. Lakecursor finds the most recent completed write at or before the boundary and links writes in completion order. Writes sharing a completion time share a position. The latest 100 positions supply history. The oldest visible write may have earlier archived ancestors.

A successful batch can cover multiple commits. The reader moves directly to its final write. Batch ID, input rows, duration and rates describe the whole batch. Hudi provides no file position here. The listener leaves byte and record lag unknown when it cannot measure the work remaining. It skips unrecognized offsets, offsets missing from the active timeline and queries with multiple sources. There are no idle reports. The visible head reflects the most recent observation.

## Run the smoke test

From the repository root with Lakecursor running, use `docker compose -f compose.tools.yaml run --rm hudi-spark-smoke`. A local Spark session writes a temporary copy-on-write table, reads it without monitoring, resumes with the observer, then resumes after removal. Look for `smoke.hudi_spark_*` in Datasets. The test checks all 24 distinct rows and verifies the reader position against the Lakecursor API.
