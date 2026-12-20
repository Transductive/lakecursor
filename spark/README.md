# Lakewatch for Spark Structured Streaming

This driver listener targets Java 17, Spark 3.5.7, Scala 2.12 and Iceberg 1.10.2. Use one named micro-batch query with one incremental Iceberg source on the main branch. The query and listener must use the same catalog table. An optional dataset alias lets other engines report the same table under the same Lakewatch name.

## Attach to an existing stream

Build with `mvn package` in this directory and include `target/lakewatch-spark-0.1.0-SNAPSHOT.jar` with `--jars`. The application supplies Spark and `iceberg-spark-runtime-3.5_2.12`. Upgrade the Lakewatch server before deploying clients that send `spark_batch`.

Register before starting the query. Use a unique query name that stays stable across restarts. The short form uses the table identifier as the dataset and leaves checkpoint reporting off.

```java
import io.transductive.lakewatch.LakewatchSpark;

String name = "orders-rollup";
String table = "prod.sales.orders";
try (var observer = LakewatchSpark.watch(spark, "lakewatch", name, table)) {
    var query = spark.readStream().format("iceberg").load(table)
            .writeStream().queryName(name)
            .format("parquet").option("path", outputPath)
            .option("checkpointLocation", checkpointPath).start();
    query.awaitTermination();
}
```

For a query with durable checkpoint storage, opt into recovery positions and choose a shared dataset name with the longer form.

```java
var config = new LakewatchSpark.Config(
        "lakewatch", name, table, "sales.orders", true);
var observer = LakewatchSpark.watch(spark, config);
```

Call `observer.close()` to detach from a running job. Remove the registration and JAR to deploy without Lakewatch. Keep the existing source, sink and checkpoint location. The listener never reads or writes Spark checkpoint files, modifies the query plan or installs executor code.

## How positions work

- The [Spark listener](https://spark.apache.org/docs/3.5.7/api/java/org/apache/spark/sql/streaming/StreamingQueryListener.html) receives completed micro-batches. Repeated offsets and idle callbacks send no reports. Each query start creates a fresh run.
- [Iceberg's incremental offset](https://github.com/apache/iceberg/blob/apache-iceberg-1.10.2/spark/v3.5/spark/src/main/java/org/apache/iceberg/spark/source/SparkMicroBatchStream.java#L335-L434) identifies a snapshot and an exclusive file position. File 1 of 3 reports progress. File 3 of 3 confirms completion. A batch can stop at position zero in the next snapshot. In that case the listener checks ancestry and the starting offset before crediting the preceding append.
- Spark can omit the latest source offset under rate limiting. A background thread refreshes the table metadata once per advancing batch. It reports a changed head and up to 100 parent-linked snapshots. This adds metadata I/O. It performs no extra data scan. Gaps in the observed history can leave lag unknown.
- Input rows, trigger duration and rates describe the whole micro-batch. File position applies to its ending snapshot. Missing measurements are omitted. The driver sends no rows, file paths, query plans or raw offset JSON.
- With checkpoint reporting enabled, Lakewatch reports the last fully processed snapshot covered by a successful [Spark micro-batch commit](https://github.com/apache/spark/blob/v3.5.7/sql/core/src/main/scala/org/apache/spark/sql/execution/streaming/MicroBatchExecution.scala#L724-L733). The application is responsible for durable storage. The report makes no assertion about external sink side effects.
- The listener checks the Spark 3.5 Iceberg source description and version 1 offset format. Other sources, multi-source queries, unknown formats and full-table offsets are skipped. Delivery is best effort through a bounded queue of 128 batches with one transport retry per event. Failed metadata reads or network requests can drop observations.

## Smoke test

Run `docker compose up -d --build lakewatch` and then `docker compose run --rm spark-smoke` from the project root. The smoke profile reports checkpoints by default. Set `LAKEWATCH_SPARK_CHECKPOINTS=false` to test processing alone. Both runs use Spark's own checkpoint directory.

For a standalone Maven test, run `mvn -Psmoke verify`. Add `"-Dlakewatch.url=http://127.0.0.1:7878"` to forward reports to a running Lakewatch instance. Use `"-Dlakewatch.checkpoints=false"` to suppress checkpoint reports.

The test writes Iceberg snapshots to a temporary Hadoop catalog and limits the stream to one file per batch. It starts with plain Spark, resumes with the listener and restores again after removing it. It verifies partial offsets, snapshot completions, 24 distinct output rows and zero callbacks after removal. Only the middle run appears in Lakewatch. The dashboard keeps the last observed head when the unmonitored job reads its final append.

## Deployment

The reader JAR sends JSON over HTTP(S). `lakewatch` means `http://lakewatch:7878/`. A URL such as `https://metrics.example.org/lakewatch/` preserves the gateway prefix. For gRPC, add `lakewatch-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakewatch:50051` or `grpcs://metrics.example.org` (TLS, port 443). With that JAR an HTTP(S) endpoint can also negotiate Protobuf bodies. Keep credentials out of the address. Set the following variables in the Spark driver environment.

- For Basic Auth set `LAKEWATCH_BASIC_USER` and either `LAKEWATCH_BASIC_PASSWORD_FILE` pointing to a mounted UTF-8 secret or `LAKEWATCH_BASIC_PASSWORD`. Leave all three unset for an open deployment. Credentials stay out of job configuration and checkpoints.
- For an HTTP forward proxy set `LAKEWATCH_PROXY_URL=http://proxy.example.org:3128`. This applies only to Lakewatch requests and uses CONNECT for gRPC and HTTPS destinations. The client does not follow redirects or implement proxy authentication. Omit this setting to use JVM networking defaults.
- Restrict the endpoint and credentials to trusted jobs. Use TLS outside isolated local networks.

Build the thin reader from the repository with the sibling `java/` directory present. For the optional shared transport, run `mvn -f java-grpc/pom.xml package` from the repository root and add the resulting JAR to the same classpath.
