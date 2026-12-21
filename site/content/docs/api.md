# API Reference

Wrap an existing Flink source or Spark streaming reader. All four integrations send the same [reader events](@/docs/sdk.md). The Java 17 references below come from the same build as the runtime JARs.

## Iceberg on Apache Flink

- [Flink Javadoc](api/flink/index.html)
- [LakewatchIceberg](api/flink/io/transductive/lakewatch/LakewatchIceberg.html) wraps an existing source and observes the coordinator.
- [LakewatchClient.Config](api/flink/io/transductive/lakewatch/LakewatchClient.Config.html) identifies a dataset, branch and reader.
- [LakewatchFlink](api/flink/io/transductive/lakewatch/LakewatchFlink.html) handles ordered streams with explicit application boundaries.

## Iceberg on Apache Spark

- [Spark Javadoc](api/spark/index.html)
- [LakewatchSpark](api/spark/io/transductive/lakewatch/LakewatchSpark.html) intercepts one load and returns Spark's own DataFrame through [WatchedStream](api/spark/io/transductive/lakewatch/WatchedStream.html).
- [LakewatchSpark.Config](api/spark/io/transductive/lakewatch/LakewatchSpark.Config.html) chooses the query, catalog table, shared dataset and checkpoint policy.

## Hudi on Apache Flink

- [Flink Javadoc](api/hudi-flink/index.html)
- [LakewatchHudiFlink](api/hudi-flink/io/transductive/lakewatch/LakewatchHudiFlink.html) wraps an existing Hudi Source V2 and observes split acknowledgements.
- [LakewatchHudiFlink.Config](api/hudi-flink/io/transductive/lakewatch/LakewatchHudiFlink.Config.html) sets a shared dataset alias, reader name and reporting endpoint.

## Hudi on Apache Spark

- [Spark Javadoc](api/hudi-spark/index.html)
- [LakewatchHudiSpark](api/hudi-spark/io/transductive/lakewatch/LakewatchHudiSpark.html) observes one Hudi stream and returns Spark's own DataFrame through [WatchedStream](api/hudi-spark/io/transductive/lakewatch/WatchedStream.html).
- [LakewatchHudiSpark.Config](api/hudi-spark/io/transductive/lakewatch/LakewatchHudiSpark.Config.html) chooses the query, Hudi table root, dataset alias and checkpoint policy.

## Other Engines

Follow the [v1 specification](@/docs/sdk.md). The [protobuf definition](files/lakewatch.proto) describes the gRPC method and field types. The [example requests](files/reader-v1.jsonl) exercise both position types, partial file progress and an expired checkpoint.

## Build Locally

Run `mise run sdk` from the repository root. The archive in `dist/lakewatch-sdk-v1.tar.gz` includes one runtime JAR and a matching Javadoc JAR per connector. Select the runtime JAR for your table format and engine.
