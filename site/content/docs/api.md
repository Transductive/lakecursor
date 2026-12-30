# API Reference

Wrap an existing Flink source or Spark streaming reader. All readers send the same [reader events](@/docs/sdk.md). The Java 17 references below come from the same build as the runtime JARs.

## Iceberg on Apache Flink

- [Flink 2.0 Javadoc](api/flink/index.html), [Flink 2.1 Javadoc](api/flink-2.1/index.html), [Flink 2.2 Javadoc](api/flink-2.2/index.html) and [Flink 2.3 Javadoc](api/flink-2.3/index.html)
- [LakecursorIceberg](api/flink/io/transductive/lakecursor/LakecursorIceberg.html) wraps an existing source and observes the coordinator.
- [LakecursorClient.Config](api/flink/io/transductive/lakecursor/LakecursorClient.Config.html) identifies a dataset, branch and reader.
- [LakecursorFlink](api/flink/io/transductive/lakecursor/LakecursorFlink.html) handles ordered streams with explicit application boundaries.

## Iceberg on Apache Spark

- [Spark 3.5 Javadoc](api/spark/index.html) and [Spark 4.1 Javadoc](api/spark-4.1/index.html)
- [LakecursorSpark](api/spark/io/transductive/lakecursor/LakecursorSpark.html) intercepts one load and returns Spark's own DataFrame through [WatchedStream](api/spark/io/transductive/lakecursor/WatchedStream.html).
- [LakecursorSpark.Config](api/spark/io/transductive/lakecursor/LakecursorSpark.Config.html) chooses the query, catalog table, shared dataset and checkpoint policy.

## Delta Lake on Apache Spark

- [Spark 4.1 Javadoc](api/delta-spark-4.1/index.html)
- [LakecursorDeltaSpark](api/delta-spark-4.1/io/transductive/lakecursor/LakecursorDeltaSpark.html) observes a named change data feed through Spark's native source offsets.
- [LakecursorDeltaSpark.Config](api/delta-spark-4.1/io/transductive/lakecursor/LakecursorDeltaSpark.Config.html) selects the query, table path, optional dataset alias and checkpoint policy.

## Hudi on Apache Flink

- [Flink 2.0 Javadoc](api/hudi-flink/index.html) and [Flink 2.1 Javadoc](api/hudi-flink-2.1/index.html)
- [LakecursorHudiFlink](api/hudi-flink/io/transductive/lakecursor/LakecursorHudiFlink.html) wraps an existing Hudi Source V2 and observes split acknowledgements.
- [LakecursorHudiFlink.Config](api/hudi-flink/io/transductive/lakecursor/LakecursorHudiFlink.Config.html) sets a shared dataset alias, reader name and reporting endpoint.

## Hudi on Apache Spark

- [Spark 3.5 Javadoc](api/hudi-spark/index.html) and [Spark 4.1 Javadoc](api/hudi-spark-4.1/index.html)
- [LakecursorHudiSpark](api/hudi-spark/io/transductive/lakecursor/LakecursorHudiSpark.html) observes one Hudi stream and returns Spark's own DataFrame through [WatchedStream](api/hudi-spark/io/transductive/lakecursor/WatchedStream.html).
- [LakecursorHudiSpark.Config](api/hudi-spark/io/transductive/lakecursor/LakecursorHudiSpark.Config.html) chooses the query, Hudi table root, dataset alias and checkpoint policy.

## Kafka

Configure the [Kafka collector](@/docs/kafka.md) to poll consumer group and partition offsets directly from the broker. The [table-topic smoke](@/docs/kafka.md#table-topic-smoke) demonstrates these offsets alongside direct Iceberg readers of the same materialized data.

## Other Engines

Follow the [v1 specification](@/docs/sdk.md). The [protobuf definition](files/lakecursor.proto) describes the gRPC method and field types. The [example requests](files/reader-v1.jsonl) exercise both position types, partial file progress and an expired checkpoint.

## Build Locally

Run `mise run sdk` from the repository root. The archive in `dist/lakecursor-sdk-v1.tar.gz` includes one runtime JAR and a matching Javadoc JAR per connector. Select the runtime JAR for your table format and engine.
