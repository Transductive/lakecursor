# Apache Hudi on Spark Structured Streaming

Observe one incremental Hudi source from a Spark driver. Lakewatch reports the last completed write reached by each successful micro-batch, alongside the newest completed write on the table.

## Connect a reader

The reader JAR sends JSON over HTTP(S). `lakewatch` means `http://lakewatch:7878/`. A URL such as `https://metrics.example.org/lakewatch/` preserves the gateway prefix. For gRPC, add `lakewatch-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakewatch:50051` or `grpcs://metrics.example.org` (TLS, port 443). With that JAR an HTTP(S) endpoint can also negotiate Protobuf bodies.

Build with `mvn package` in `hudi-spark/` and pass `target/lakewatch-hudi-spark-0.1.0-SNAPSHOT.jar` to Spark with `--jars`. The application supplies Java 17, Spark 3.5.7 for Scala 2.12 and Hudi 1.2.1 (`hudi-spark3.5-bundle_2.12`). The listener expects a single `HoodieStreamSourceV2` source using completion-time offsets on Hudi table version 8 or later.

Use your existing Hudi-enabled Spark session and checkpoint location. Pass the same table root to the observer and `load`. Choose a stable dataset label shared with other readers, and a unique query name.

```java
import io.transductive.lakewatch.LakewatchHudiSpark;

String path = "s3a://warehouse/sales/orders";
String name = "orders-rollup";
try (var observer = LakewatchHudiSpark.watch(
        spark, "lakewatch", name, path, "sales.orders")) {
    var query = spark.readStream().format("hudi").load(path)
            .writeStream().queryName(name)
            .format("parquet").option("path", outputPath)
            .option("checkpointLocation", checkpointPath).start();
    query.awaitTermination();
}
```

The short form tracks processing only. If the checkpoint location is durable, opt into checkpoint reporting using the longer form.

```java
var config = new LakewatchHudiSpark.Config(
        "lakewatch", name, path, "sales.orders", true);
var observer = LakewatchHudiSpark.watch(spark, config);
```

Call `observer.close()` to detach. Spark can restore the same checkpoint before, during and after monitoring. Configure [Basic Auth or an HTTP proxy](../deploy/README.md) in the driver environment.

## Read the position

The driver checks Hudi's active timeline in a background worker when the source offset advances. Hudi's `offsetCommitTime` is a completion-time boundary. A cleaner operation can advance that boundary without adding a write. Lakewatch finds the most recent completed write at or before the boundary and links writes in completion order. Writes sharing a completion time share a position. The latest 100 positions supply history. The oldest visible write may have earlier archived ancestors.

A successful batch can cover multiple commits. The reader moves directly to its final write. Batch ID, input rows, duration and rates describe the whole batch. Hudi provides no file position here. The listener leaves byte and record lag unknown when it cannot measure the work remaining. It skips unrecognized offsets, offsets missing from the active timeline and queries with multiple sources. There are no idle reports. The visible head reflects the most recent observation.

## Run the smoke test

From the repository root with Lakewatch running, use `docker compose run --rm hudi-spark-smoke`. A local Spark session writes a temporary copy-on-write table, reads it without monitoring, resumes with the observer, then resumes after removal. Look for `smoke.hudi_spark_*` in Datasets. The test checks all 24 distinct rows and verifies the reader position against the Lakewatch API.
