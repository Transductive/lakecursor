# Delta Lake on Spark 4.1

Use this driver listener for a single path-based Delta change data feed (CDF) in Spark Structured Streaming. It observes completed micro-batches and keeps the original DataFrame, query and checkpoint intact.

## Choose the runtime

Tested with Java 17, Apache Spark 4.1.4, Scala 2.13.17 and [`io.delta:delta-spark_4.1_2.13:4.5.0`](https://repo.maven.apache.org/maven2/io/delta/delta-spark_4.1_2.13/4.5.0/). Supply Spark and Delta in your job, including the standard Delta session extension and catalog. The Lakecursor JAR contains only the observer and shared reporting code.

Use a Lakecursor server and [reader SDK](https://github.com/Transductive/lakecursor/releases/latest/download/lakecursor-sdk-v1.tar.gz) from v0.0.4 or later. Pass `lakecursor-spark-delta-4.1_2.13-<version>.jar` to Spark with `--jars`. To build the JAR from source, run `mvn -f apache-spark/delta-lake/v4.1.x/pom.xml package` from the repository root.

## Attach to a feed

Enable [change data feed](https://docs.delta.io/delta-change-data-feed/) on the table before writing the changes you need. Keep your existing reader options, transformations, output and checkpoint location.

```java
import io.transductive.lakecursor.LakecursorDeltaSpark;

String name = "orders-rollup";
var reader = spark.readStream().format("delta").option("readChangeFeed", "true");
try (var watched = LakecursorDeltaSpark.watch(reader, "lakecursor", name)) {
    var orders = watched.load(path);
    var query = orders.writeStream().queryName(name)
            .format("parquet").option("path", output)
            .option("checkpointLocation", checkpoint).start();
    query.awaitTermination();
}
```

Use a unique query name. The one-load handle detaches automatically at termination. Closing it early stops reporting and leaves Spark running. Keep the handle open for the query lifetime. The default dataset is `delta:<table UUID>`. The observer checks the offset against the table ID and never sends the table path.

For a stable label and durable checkpoint reports, use `LakecursorDeltaSpark.watch(reader, endpoint, name, "sales.orders", true)`. Use a distinct alias if the table is replaced. Processing is always reported. Only enable checkpoint reporting with durable Spark checkpoint storage. If you already have the DataFrame, register `LakecursorDeltaSpark.watch(spark, new LakecursorDeltaSpark.Config(endpoint, name, path, alias, true))` before starting the writer and close it after termination.

## Read the position

The reader reports the transaction log version **through which Spark has finished reading**. For example, after reading the update preimage and postimage at `_commit_version = 7`, Spark can return a base offset for version 8. Lakecursor reports 7. A partial initial snapshot or a schema barrier does not advance the pointer.

The adapter reads Spark's Delta source offsets on the driver. It does not scan the stream or compute a row maximum. A batch can cover multiple commits, including versions with no row changes. Downstream filtering can also change the maximum version in the output. The version pointer describes source progress.

On each head advance, the listener reports missing versions from the latest 100 commits in the cached Delta log, plus the reader position. The graph can retain earlier reports. The links describe log order. They do not imply that historical files or CDF rows are still available. The head refreshes on completed batches. Gaps leave lag unknown. The listener sends no estimated file counts, bytes or commit timestamps. Other Spark batch metrics describe the whole trigger.

## Run the smoke

From the repository root, run `mise run up` then `mise run smoke:delta-spark-4.1`. In Consumers, find `spark-delta` under `smoke.delta_spark_*`. Set `LAKECURSOR_SPARK_CHECKPOINTS=false` to omit checkpoint reports. Spark still uses its original checkpoint.

The test splits version 0 across two batches, reads a plain append, observes an update and a delete, then removes the listener and restarts. It checks all nine change rows, their `_commit_version` values and change types, and verifies the reported position against the server. The last watched position is 3. The final unobserved append is version 4.
