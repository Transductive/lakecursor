# Recovering a version 1001 savepoint

Use this adapter only for the temporary checkpoint format written by the Iceberg wrapper at commit `4475382`. It has no Lakewatch imports, reporting endpoint or persistent state. The adapter reads the embedded Iceberg bytes and delegates all writes to Iceberg's native serializer. It is outside the main client build.

1. Keep the original savepoint and the existing source UID. Use the same compatible Flink and Iceberg versions. This path was tested with Flink 1.20.6 and Iceberg 1.10.2.
2. Include [LegacyIcebergRestore.java](LegacyIcebergRestore.java) in your job under `io/transductive/migration/`, or add the separate `lakewatch-legacy-restore.jar` to the job. Remove the reporting wrapper and its dependency.
3. Replace the first argument to `env.fromSource` with `new io.transductive.migration.LegacyIcebergRestore<>(iceberg)` and restore the previous savepoint. The adapter never contacts Lakewatch.
4. Stop the running job with a new savepoint in a separate location. Use the new savepoint to restore the original Iceberg source with the adapter removed. The normal observer can also be added to that source.

The adapter cannot recover missing Iceberg files, change connector versions or migrate other operator state. It never modifies the original savepoint.
