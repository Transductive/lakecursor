# Hudi on Spark 4.1

Use Java 17, Spark **4.1.1**, Scala 2.13 and `hudi-spark4.1-bundle_2.13` 1.2.1. The Hudi table must be version 8 or later.

**Compatibility limit.** Hudi 1.2.1 embeds a Jackson Scala module that requires Databind 2.20.x. With stock Spark 4.1.4 and Databind 2.21.2, Hudi fails while initializing its streaming offset, before the first batch. The tested combination uses Spark 4.1.1.

## Connect a reader

Run `mvn package` in `apache-spark/apache-hudi/v4.1.x`. Pass `target/lakecursor-spark-hudi-4.1_2.13-<version>.jar` to `spark-submit --jars` alongside the Hudi bundle. Load just one version of the reader.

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

The reader follows one named query and resolves each completion-time offset to a completed write on the active timeline. The short form reports processing only. Pass a dataset alias and `true` after the query name to enable checkpoint reporting. Spark owns the DataFrame and checkpoint.

Run `mise run smoke:hudi-spark-4.1` from the repository root to write a Hudi table and restore the query with the listener enabled and removed.
