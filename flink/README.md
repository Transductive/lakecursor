# Lakewatch for Apache Flink

The client is a small Java 17 JAR for Flink 1.20. The build uses Flink 1.20.6. The operator uses Flink's provided API, Jackson and SLF4J. The MiniCluster, Iceberg 1.10.2 connector and Hadoop client are test dependencies. There is no collector or catalog client in the delivered JAR.

## Watch the test job

From the Lakewatch repository root with Docker running, start the main service and launch the smoke tests.

```sh
docker compose up -d --build lakewatch
docker compose run --rm flink-smoke
```

The initial Maven download is cached in a Compose volume. Open [Datasets](http://127.0.0.1:7878/?page=datasets), select the `smoke.iceberg_*` table named in the log and click **Go live**. Reload Datasets when the second job starts to pick up its new table. In [Consumers](http://127.0.0.1:7878/?page=consumers), expand a reader to see the exact snapshot IDs and times. The default runs two jobs in sequence.

| Mode | Reader | What to expect |
| --- | --- | --- |
| `off` | `flink-incremental` | Processing advances. Checkpoint lag stays null and the checkpoint panel stays hidden. |
| `on` | `flink-checkpointed` | Flink checkpoints every two seconds. The checkpoint can trail the processed snapshot. |
| `both` | Both readers | Separate tables and jobs, 30 seconds each by default. |

Use the Compose environment variables for a single longer run. For example, in PowerShell, run a five-minute job without checkpointing.

```powershell
$env:LAKEWATCH_FLINK_MODE = "off"
$env:LAKEWATCH_FLINK_SECONDS = "300"
docker compose run --rm flink-smoke
Remove-Item Env:LAKEWATCH_FLINK_MODE, Env:LAKEWATCH_FLINK_SECONDS
```

The duration accepts whole seconds from 30 to 300 per job. The clock starts when Flink reports RUNNING. Build time, cluster startup and cancellation are additional. JUnit cleans up the temporary table. The Lakewatch reports stay in the configured store under normal retention, with the latest pointers available after the job stops. Use a disposable Lakewatch instance if test history is unwanted.

### Maven and JDK 17

Run these from `flink/`. Normal unit tests use an in-process HTTP receiver and require no Lakewatch server. The smoke profile requires an accessible Lakewatch service. Quote the system properties in PowerShell.

```sh
mvn test
mvn -Psmoke "-Dlakewatch.url=http://127.0.0.1:7878" "-Dlakewatch.mode=on" "-Dlakewatch.seconds=30" verify
mvn package
```

[MockIcebergSource](src/test/java/io/transductive/lakewatch/MockIcebergSource.java) creates a local Iceberg v2 table, writes two starting snapshots and continues committing small Avro files. The real Iceberg streaming source reads from the earliest snapshot into the Lakewatch operator and a Flink print sink. Each file has two synthetic rows. The first row reports the observed metadata and in-flight position. The second row completes that snapshot. A short delay makes motion visible. Only the print sink receives rows.

[LakewatchSmokeIT](src/test/java/io/transductive/lakewatch/LakewatchSmokeIT.java) polls the job and Lakewatch while appending every three seconds. It leaves time at the end to catch up, then checks that the reader moved, every row was counted, the final processed ID equals the actual Iceberg head, processing lag is zero and the checkpoint matches the selected mode. It cancels the streaming job on exit. A missing HTTP report or crashed job can fail the smoke test.

## Integrate a reader

Include `target/lakewatch-flink-0.1.0-SNAPSHOT.jar` in your job. Running `mvn install` also makes `io.transductive:lakewatch-flink:0.1.0-SNAPSHOT` available in the local Maven repository. Use a service URL reachable from each TaskManager.

[LakewatchFlink](src/main/java/io/transductive/lakewatch/LakewatchFlink.java) accepts a serializable boundary callback. Here `input` is an ordered DataStream whose application records expose a snapshot ID and explicit first and last markers. The metadata method returns a `LakewatchClient.Snapshot`. Call `observed` for discovered snapshots, marking only a confirmed current reference head as such.

```java
var config = new LakewatchClient.Config("http://lakewatch:7878",
        "sales.orders", "orders-rollup", "main");

var tracked = input.flatMap(new LakewatchFlink<OrderEvent>(config, (row, reader) -> {
    if (row.isFirstInSnapshot()) {
        reader.observed(row.snapshotMetadata(), row.isObservedHead());
        reader.progress(row.snapshotId(), null);
    }
    if (!row.isLastInSnapshot()) return null;
    return new LakewatchFlink.Completion(row.snapshotId(), null, null, null);
})).returns(input.getType()).name("Lakewatch").uid("orders-lakewatch");
```

A completion means the reader has consumed all work through that snapshot and forwarded the final record. Optional arguments are bytes, records and duration in milliseconds for that completed interval. Leave unknown values null. The operator records the latest completed snapshot in Flink operator state at each barrier. Only a completed checkpoint callback reports the corresponding captured pointer. Aborted, superseded and unchanged checkpoints produce no new report. A checkpoint is not proof of a downstream external sink commit.

**Boundary requirements** — Ordinary Iceberg rows do not identify the end of an entire snapshot. The fixture can determine this because it controls the data and uses one ordered subtask, one file per snapshot and an explicit batch marker. For parallel splits, filters, empty snapshots or rewrites, supply completion from a coordinator that knows which work is finished. This operator reports each subtask separately. It cannot infer a global position, or completion of a snapshot that emitted no rows, from a row stream alone.

For source-level instrumentation, use [LakewatchClient](src/main/java/io/transductive/lakewatch/LakewatchClient.java) directly with a stable instance identifier. Send `observed`, `progress`, `processed` and optionally `checkpoint` from the corresponding source callbacks. Close it on shutdown. The client uses one ordered asynchronous HTTP sender per instance, a 128-report queue and one transport retry with the same event ID. Delivery is best effort. Overload, shutdown and network failures can drop reports. No rows, file paths or heartbeats are sent to Lakewatch.
