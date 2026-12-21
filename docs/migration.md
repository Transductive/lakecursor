# Migrating from Lakewatch

Existing v1 readers can keep reporting while you upgrade the server. Keep their HTTP address, gateway prefix and credentials working until the last job switches over.

## Upgrade the service

1. Stop the old writer and back up the entire SQLite file or PostgreSQL database. In-memory history ends when the process stops.
2. Rename the server environment prefix from `LAKEWATCH_` to `LAKECURSOR_`. Keep the values, including your database URL, retention settings, Basic Auth secrets and HTTP base path. The new binary rejects legacy settings in its environment. The OTLP exporter settings are unchanged.
3. Use the `lakecursor` executable or run `mise run up` from a checkout. For Docker without mise, run `docker compose -f compose.build.yaml up -d --build lakecursor`. Before routing traffic, check the dataset list and confirm an unauthenticated request to the protected health endpoint returns 401.
4. Update OpenTelemetry queries from `lakewatch.reader.*` to `lakecursor.reader.*` and the service name from `lakewatch` to `lakecursor`. Retain the old series in historical queries.

For Compose SQLite, use `docker volume ls` to identify the existing volume. Set `LAKECURSOR_DATA_VOLUME` to its exact name and keep the original database filename. For example, if the old project name was `lakewatch` and the database file was `lakewatch.db`, use these settings. Opening in `rw` mode prevents SQLite from creating an empty file if the mount is wrong.

```dotenv
LAKECURSOR_DATA_VOLUME=lakewatch_lakewatch-data
LAKECURSOR_DATABASE_URL=sqlite:///data/lakewatch.db?mode=rw
```

On first open the writer renames the existing `lakewatch_` tables to `lakecursor_` in one transaction. The PostgreSQL role must own them. The server refuses to merge databases containing both sets of tables. To roll back, stop the new service and restore the backup before running the old version.

## Upgrade streaming jobs

Replace the reader JAR and update imports from `io.transductive.lakewatch` to `io.transductive.lakecursor`. Keep the job's dataset, reference, consumer, source UID and native checkpoint location. No state conversion is required. Rename the Java settings to `LAKECURSOR_*`. During a rolling upgrade the new reader still accepts the old credential, proxy and report limit names as fallbacks.

| Lakewatch v0.0.1 | Lakecursor artifact | Java entry point |
| --- | --- | --- |
| `lakewatch-flink` | `lakecursor-flink-iceberg-1.20` | `LakecursorIceberg` |
| `lakewatch-hudi-flink` | `lakecursor-flink-hudi-1.20` | `LakecursorHudiFlink` |
| `lakewatch-spark` | `lakecursor-spark-iceberg-3.5_2.12` | `LakecursorSpark` |
| `lakewatch-hudi-spark` | `lakecursor-spark-hudi-3.5_2.12` | `LakecursorHudiSpark` |
| `lakewatch-grpc` | `lakecursor-grpc` | Optional transport |

The [v1 protocol](protocol.md) keeps the same event fields, HTTP routes and gRPC method `/lakewatch.v1.Ingestion/Report`. Keep this method in proxy rules. Both `/lakecursor.proto` and `/lakewatch.proto` serve the schema.

## Published images

The standalone [Compose download](../compose.yaml) runs the last public Lakewatch images with their original `LAKEWATCH_*` settings and service name. Use it in a separate directory for the no-build demo. Use the [source build](../compose.build.yaml) and [Lakecursor settings](../.env.example) for the new deployment.
