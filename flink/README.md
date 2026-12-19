# Lakewatch for Apache Flink

Wrap the streaming Iceberg source on the way into Flink. All workers use Iceberg's original reader. The coordinator sends Lakewatch one consumer position with worker details. There is no Lakewatch operator in the data path.

## Attach to a pipeline

Use Java 17, Flink 1.20.6 and the Iceberg 1.10.2 runtime for Flink 1.20. Both runtimes are provided by the job. From `flink/`, run `mvn package` and include `target/lakewatch-flink-0.1.0-SNAPSHOT.jar` in your job. Alternatively, `mvn install` installs `io.transductive:lakewatch-flink:0.1.0-SNAPSHOT` locally.

For an existing `env.fromSource(...)` call, replace its first argument with `LakewatchIceberg.wrap(iceberg, config)`. Keep the source UID stable for restores. If starting from Iceberg's `buildStream(env)`, use `build()` and pass the correct projected output type to Flink.

```java
import io.transductive.lakewatch.LakewatchClient;
import io.transductive.lakewatch.LakewatchIceberg;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.source.IcebergSource;

// Existing Flink environment, Iceberg TableLoader and projected Iceberg Schema.
var iceberg = IcebergSource.forRowData()
        .tableLoader(loader).project(schema).streaming(true).build();
var config = new LakewatchClient.Config("http://lakewatch:7878",
        "sales.orders", "orders-rollup", "main");

var rows = env.fromSource(LakewatchIceberg.wrap(iceberg, config),
        WatermarkStrategy.noWatermarks(), "Orders",
        InternalTypeInfo.of(FlinkSchemaUtil.convert(schema))).uid("orders-source");
```

Use a URL reachable from the JobManager. Use a unique stable consumer name for each logical source reading the dataset and reference. The reference label must match the branch read by the source. The wrapper leaves the scan, filters, assigner, source parallelism and checkpoint schedule to the job.

## Watch real split assignments

Run these commands in the Lakewatch repository root with Docker running.

```sh
docker compose up -d --build lakewatch
docker compose run --rm flink-smoke
```

Expand a reader in [Consumers](http://127.0.0.1:7878/?page=consumers). Under **Source workers**, each worker shows its assigned split, last finished split and count for this coordinator run. In [Datasets](http://127.0.0.1:7878/?page=datasets), select the `smoke.iceberg_*` table printed in the logs, select its reader and click **Go live**. Snapshot links in the inspector jump to that revision. Reload Datasets to pick up a newly created table.

| Mode | Reader | What to expect |
| --- | --- | --- |
| `off` | `flink-incremental` | Three workers. Processing advances without any checkpoint series. |
| `on` | `flink-checkpointed` | Three workers. Flink checkpoints every two seconds. |
| `both` | Both readers | Default. Separate tables and jobs, 30 seconds each. |
| `rescale` | `flink-rescaled` | Stop three workers with work in flight, then restore from a savepoint with two workers under the same consumer name. |

To try a five-minute run after rescaling, use PowerShell.

```powershell
$env:LAKEWATCH_FLINK_MODE = "rescale"
$env:LAKEWATCH_FLINK_SECONDS = "300"
docker compose run --rm flink-smoke
Remove-Item Env:LAKEWATCH_FLINK_MODE, Env:LAKEWATCH_FLINK_SECONDS
```

The duration accepts whole seconds from 30 to 300 per job. The clock starts at RUNNING, after the optional rescale. Build time, cluster startup, savepoint preparation and cancellation are additional. The initial Maven download is cached in a Compose volume. JUnit removes the temporary table. Lakewatch retains the reports under normal retention.

With Maven and JDK 17, run from `flink/`. Ordinary unit tests use a local HTTP receiver and require no server. The smoke profile requires a running Lakewatch instance.

```sh
mvn test
mvn -Psmoke "-Dlakewatch.url=http://127.0.0.1:7878" "-Dlakewatch.mode=rescale" "-Dlakewatch.seconds=30" verify
```

[MockIcebergSource](src/test/java/io/transductive/lakewatch/MockIcebergSource.java) writes real Iceberg v2 snapshots with six separate two-row Avro files apiece. Only the test print sink adds a delay, so some workers finish sooner. [LakewatchSmokeIT](src/test/java/io/transductive/lakewatch/LakewatchSmokeIT.java) polls the running job and API, checks distinct simultaneous assignments, worker counts, movement, final head and lag, and the selected checkpoint behavior. The source needs no row markers.

## What is counted

- The coordinator reads the accepted scan range and its splits. With unambiguous Iceberg file sequence numbers it can separate multiple snapshots in one scan. If a split combines snapshots or their origins are ambiguous, the whole range advances together. The observed head is the latest reported enumeration boundary.
- Each assignment opens work for a worker. An Iceberg completion acknowledgement closes only its matching split. A returned split remains outstanding. Completed later plans wait for earlier ones. In the UI, split numbers start at one within each plan. Workers can receive several assignments after a restore. The UI shows the first outstanding assignment known to the coordinator for each worker.
- **Processed** means the source acknowledged all planned splits through that snapshot. A downstream transaction may still be open. Lag uses Iceberg snapshot summaries. Actual bytes and records processed stay unknown because the wrapper does not inspect records.
- **Checkpoint** uses the last fully processed revision captured at the barrier and advances on Flink's successful acknowledgement. Without checkpointing, completed splits still advance processing.
- The coordinator coalesces worker changes every 250 ms. It emits no heartbeat and sends no file paths or rows. For more than 1,024 observed workers only aggregate progress is sent. HTTP delivery is best effort through one ordered 128-report queue with one transport retry per request.

## Restarts and compatibility

The wrapper saves a versioned envelope around Iceberg's own enumerator checkpoint. It adds the processed pointer and pending plans with compact file-range identifiers. Completed plans are discarded. Worker indices and counts reset on restore. Flink can give already open splits directly to other workers, so their new owner may first appear at completion. A fresh run without restored state starts tracking its own plans. Do not use displayed split numbers to match work across runs.

Keep the wrapper installed when restoring its checkpoints. An unwrapped Iceberg source cannot read the envelope. When restoring a plain Iceberg checkpoint that lacks the tracking data, the wrapper lets Iceberg resume and suspends reporting for that coordinator because it cannot prove the open assignments. Use a fresh tracked start for the first deployment. Test savepoint compatibility before upgrading.

[IcebergPlans](src/main/java/io/transductive/lakewatch/IcebergPlans.java) uses read-only reflection against the pinned connector's internal streaming planner to obtain scan boundaries and cached table metadata. No extra scan is issued. If those internals are unavailable the observer logs a warning and suspends reporting. Bounded sources are outside this integration.

[LakewatchFlink](src/main/java/io/transductive/lakewatch/LakewatchFlink.java) remains available for applications that already supply custom completion boundaries. Use only one reporting path per logical source.
