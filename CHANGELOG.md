# Changelog

## Unreleased

- Rename the project to Lakecursor. See the [migration guide](docs/migration.md) for
  configuration, database upgrades, Java imports and OpenTelemetry names.
- Reader JAR names now include the engine, table format and engine release line.
  Spark JARs also identify the Scala binary version. See the [reader guide](README.md#choose-the-reader-jar)
  for the mapping. Replace the old JAR, update the class names and keep the original source UIDs.
- Share Flink coordinator and Spark listener logic across connectors. Connector
  adapters are selected at build time. Lakecursor adds no checkpoint state.

## 0.0.1

Lakewatch tracks streaming readers on Apache Iceberg and Apache Hudi. The first
release includes the server, browser dashboard, four Java 17 integrations
and an optional gRPC transport.

- Track processed positions, optional checkpoints and the latest observed table write.
- Explore Iceberg snapshot history, branches and tags, or Hudi completion instants.
  Follow multiple readers in live mode.
- Wrap Flink sources and Spark streaming reads while the engine retains its native checkpoint format.
- Keep history in Arrow with DataFusion or use persistent PostgreSQL or SQLite storage.
  The defaults are seven days and a 50 MB metadata budget. When ancestry expires,
  readers keep their last position and lag can become unknown.
- Export OpenTelemetry metrics and configure Basic authentication and proxy routing.

### Downloads

- `lakewatch-linux-amd64.tar.gz` contains a Docker image. Load it with
  `docker load -i lakewatch-linux-amd64.tar.gz`.
- `lakewatch-sdk-v1.tar.gz` includes the runtime and Javadoc JARs, transport plugin,
  protocol definitions, examples and checksums.
- `lakewatch-site.zip` contains the standalone field guide and Javadocs.
- `SHA256SUMS` lists the SHA-256 digest for each archive.

### Try the simulator

```sh
docker run --rm -p 127.0.0.1:7879:7878 lakewatch:v0.0.1 --demo
```

Open [the demo](http://127.0.0.1:7879/) or read the
[field guide](https://transductive.github.io/lakewatch/docs/getting-started/).

### Scope

Hudi requires table version 8 or newer and a V2 streaming source. Its reader
positions use completion-time boundaries. Hudi byte and record lag are unavailable.
For Flink, automatic metadata discovery depends on the tested connector versions.
See the [API Reference](https://transductive.github.io/lakewatch/docs/api/)
for the supported entry points.
