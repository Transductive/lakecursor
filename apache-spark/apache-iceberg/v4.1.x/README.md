# Iceberg on Spark 4.1

Use Java 17, Scala 2.13 and one incremental Iceberg source on the main branch. The smoke tests use Spark 4.1.4 with `iceberg-spark-runtime-4.1_2.13` 1.12.0.

## Connect a reader

Run `mvn package` in `apache-spark/apache-iceberg/v4.1.x`. Pass the resulting `target/lakecursor-spark-iceberg-4.1_2.13-<version>.jar` to `spark-submit --jars`. Your job supplies Spark and Iceberg. Load only the Lakecursor reader matching your Spark and Scala versions.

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

The wrapper returns Spark's own DataFrame. The short form reports processing only. For checkpoint reporting, pass the public dataset name and `true` after the query name. Applications that already manage a query can register `LakecursorSpark.watch(spark, config)` before starting it and close the listener after the last progress event. Spark owns the checkpoint in either case.

## Check the source position

The driver interprets the end offset as an Iceberg snapshot ID and an exclusive file position. A partial batch leaves the processed pointer on the last fully consumed snapshot. For a streaming merge, compare this pointer with the input table's snapshot. The destination has its own snapshot history.

From the repository root, run `mise run smoke:spark-4.1` for listener removal and restore, or [run the open-lake-upsert test](../../../docs/testing.md) for a two-batch merge with a real Lakecursor server.
