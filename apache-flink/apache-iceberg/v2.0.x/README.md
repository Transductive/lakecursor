# Lakecursor for Apache Flink 2.0

Wrap the streaming Iceberg source on the way into Flink. All workers use Iceberg's original reader. The coordinator sends Lakecursor one consumer position with worker details. There is no Lakecursor operator in the data path.

## Attach to a pipeline

Use Java 17, Flink 2.0.2 and the Iceberg 1.11.0 runtime for Flink 2.0. Both runtimes are provided by the job. From `apache-flink/apache-iceberg/v2.0.x/`, run `mvn package` and include `target/lakecursor-flink-iceberg-2.0-0.0.2.jar` in your job. For local Maven use, first run `mvn -f ../../../java/pom.xml -N install` in the same directory. Then `mvn install` installs `io.transductive:lakecursor-flink-iceberg-2.0:0.0.2` locally.

For an existing `env.fromSource(...)` call, replace its first argument with `LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-rollup")`. Keep the existing source UID stable for restores, including when adding or removing Lakecursor. If starting from Iceberg's `buildStream(env)`, use `build()` and pass the correct projected output type to Flink.

```java
import io.transductive.lakecursor.LakecursorIceberg;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.source.IcebergSource;

// Existing Flink environment, Iceberg TableLoader and projected Iceberg Schema.
var iceberg = IcebergSource.forRowData()
        .tableLoader(loader).project(schema).streaming(true).build();
var watched = LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-rollup");
var rows = env.fromSource(watched,
        WatermarkStrategy.noWatermarks(), "Orders",
        InternalTypeInfo.of(FlinkSchemaUtil.convert(schema))).uid("orders-source");
```

Supply an endpoint reachable from the JobManager and a stable reader name. The coordinator reads the existing Iceberg planner's table and branch. A catalog name such as `prod.sales.orders` becomes the dataset. A path or nonstandard identifier uses `iceberg.<table UUID>` to keep the storage location private. No second scan or catalog refresh is needed.

For a shared alias across catalogs or engines, pass the existing configuration form. The branch must match the source. A mismatch suspends reporting and leaves the Flink source running.

```java
var config = new io.transductive.lakecursor.LakecursorClient.Config(
        "lakecursor", "sales.orders", "orders-rollup", "main");
var watched = LakecursorIceberg.wrap(iceberg, config);
```

## Watch real split assignments

Run these commands in the Lakecursor repository root with Docker running.

```sh
docker compose -f compose.tools.yaml up -d --build lakecursor
docker compose -f compose.tools.yaml run --rm flink-smoke
```

Expand a reader in [Consumers](http://127.0.0.1:7878/?page=consumers). Under **Source workers**, each worker shows its assigned split, last finished split and count for this coordinator run. In [Datasets](http://127.0.0.1:7878/?page=datasets), select the `smoke.iceberg_*` table printed in the logs, select its reader and click **Go live**. Snapshot links in the inspector jump to that revision. Reload Datasets to pick up a newly created table.

| Mode | Reader | What to expect |
| --- | --- | --- |
| `off` | `flink-incremental` | Three workers. Processing advances without any checkpoint series. |
| `on` | `flink-checkpointed` | Three workers. Flink checkpoints every two seconds. |
| `both` | Both readers | Default. Separate tables and jobs, 30 seconds each. |
| `rescale` | `flink-rescaled` | Stop three workers with work in flight, then restore from a savepoint with two workers under the same consumer name. |
| `catchup` | `flink-catchup` | Three checkpointed workers read one snapshot per planning poll while the branch keeps advancing. |

To watch the reader close a 100-snapshot gap over a 20-minute run, pass the backlog and duration in seconds.

```sh
mise run smoke:catchup 100 1200
```

Catchup mode commits a baseline snapshot plus the requested backlog before starting the reader. The default backlog is 100. Use a positive integer, or pass `-Dlakecursor.backlog=100` to Maven with `-Dlakecursor.mode=catchup`. New snapshots arrive about every three seconds. The test compares reported lag with the actual commit order and checks that the gap shrinks. A short run can end with work outstanding. For gaps larger than the 100-snapshot metadata window, allow time for the planner to fill the missing links. Choose **Last 250** in the graph to see the baseline and the head together.

To try a five-minute run after rescaling, pass the duration in seconds.

```sh
mise run smoke:rescale 300
```

The duration accepts whole seconds from 30 to 1,200 per job. For a single 20-minute run with checkpoints, set `LAKECURSOR_FLINK_MODE=on` and `LAKECURSOR_FLINK_SECONDS=1200`. The clock starts at RUNNING, after the optional rescale. Build time, cluster startup, savepoint preparation and cancellation are additional. The initial Maven download is cached in a Compose volume. JUnit removes the temporary table. Lakecursor retains the reports under normal retention.

With Maven and JDK 17, run from `apache-flink/apache-iceberg/v2.0.x/`. Ordinary unit tests use a local HTTP receiver and require no server. The streaming smoke tests require a running Lakecursor instance. The standalone restore test uses a local HTTP receiver.

```sh
mvn test
mvn -Psmoke "-Dit.test=NativeRestoreIT" verify
mvn -Psmoke "-Dlakecursor.url=http://127.0.0.1:7878" "-Dlakecursor.mode=rescale" "-Dlakecursor.seconds=30" verify
```

[MockIcebergSource](../common/src/test/java/io/transductive/lakecursor/MockIcebergSource.java) writes real Iceberg v2 snapshots with six separate two-row Avro files apiece. Only the test map before the print sink adds a delay, so some workers finish sooner. [LakecursorSmokeIT](../common/src/test/java/io/transductive/lakecursor/LakecursorSmokeIT.java) polls the running job and API, checks distinct simultaneous assignments, worker counts, movement, final head and lag, and the selected checkpoint behavior. The source needs no row markers.

## What is counted

- **Head** is the latest snapshot on the configured branch when Iceberg refreshed its table metadata. A single poll may plan only part of that history. Lakecursor reports the head when it changes and can include up to 100 snapshots ahead of a limited scan from the same cached metadata. Lag stays unknown across missing links. No additional refresh or heartbeat is required.
- The coordinator reads the accepted scan range and its splits. With unambiguous Iceberg file sequence numbers it can separate multiple snapshots in one scan. If a split combines snapshots or their origins are ambiguous, the whole range advances together. A poll with no new splits can still leave workers busy with earlier plans.
- Each assignment opens work for a worker. An Iceberg completion acknowledgement closes only its matching split. A returned split remains outstanding. Completed later plans wait for earlier ones. In the UI, split numbers start at one within each plan. Workers can receive several assignments after a restore. The UI shows the first outstanding assignment known to the coordinator for each worker.
- **Processed** means the source acknowledged all planned splits through that snapshot. A downstream transaction may still be open. Lag uses Iceberg snapshot summaries. Actual bytes and records processed stay unknown because the wrapper does not inspect records.
- **Checkpoint** uses the last fully processed revision captured at the barrier and advances on Flink's successful acknowledgement. Without checkpointing, completed splits still advance processing.
- The coordinator coalesces worker changes every 250 ms. It emits no heartbeat and sends no file paths or rows. For more than 1,024 observed workers only aggregate progress is sent. If Lakecursor rejects a report above `LAKECURSOR_MAX_REPORT_BYTES` (default 1 MiB), the coordinator retries with aggregate counts and the same pointer. Delivery is best effort through one ordered 128-report queue. If delivery of the latest head fails, the next matching Iceberg poll retries the original event ID. A newer head supersedes the pending retry. Successful heads are silent on idle polls.

## Adding or removing Lakecursor

The wrapper delegates split and enumerator serialization to Iceberg and returns the original enumerator state unchanged. It registers no operator state. Keep the existing source UID, connector version and compatible job graph.

- **Add** by replacing `iceberg` with `LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-rollup")`. Restore the existing native checkpoint or savepoint.
- **Remove** by passing `iceberg` directly again and dropping the Lakecursor dependency. Restore normally. The job makes no Lakecursor requests. Prior observations stay visible under Lakecursor's retention policy.

The coordinator keeps its split assignments and pending checkpoint acknowledgements in memory. Counts restart with the coordinator. Flink may restore unfinished splits directly onto readers, including several splits on a rescaled worker. Lakecursor waits for evidence that restored work has drained and reports completions from newly observed plans. An idle job may have no new position to report. This waiting applies only to reporting. Iceberg continues processing normally.

[NativeRestoreIT](../common/src/test/java/io/transductive/lakecursor/NativeRestoreIT.java) runs three MiniClusters in sequence. The first and last JVMs exclude the Lakecursor artifact. It takes savepoints partway through a scan, changes parallelism from three to two and back to three, verifies each row arrived once and checks that HTTP reports stop after removal.

Each coordinator includes its start time in reports to Lakecursor. The first report from a newer run clears the prior run's live positions, including any old checkpoint. Once a worker-confirmed position is available, lag uses the last observed branch head. For example, a fresh run that finishes 30 snapshots behind the head shows 30 snapshots of lag when all the links are known. It has no replay target from the prior run.

## Connector compatibility

[IcebergPlans](../common/src/main/java/io/transductive/lakecursor/IcebergPlans.java) uses read-only reflection against the pinned connector's internal streaming planner to obtain scan boundaries and cached table metadata. No extra scan is issued. The adapter caches field lookups for the lifetime of the coordinator. If it cannot establish the source identity or split boundaries, Lakecursor suspends reporting and the connector keeps reading. If only head lookup fails, confirmed plans can still report progress. The reader never substitutes a plan end for the observed head. Bounded sources are outside this integration.

[IcebergSplitIds](../common/src/main/java/io/transductive/lakecursor/IcebergSplitIds.java) matches worker acknowledgements by file path, start and length in the original order. Iceberg can change the task class in a split ID during serialization. All four release lines test the match against the native serializer for single-file and multi-file splits.

[LakecursorFlink](../common/src/main/java/io/transductive/lakecursor/LakecursorFlink.java) is a separate optional flat-map operator for applications that already supply custom completion boundaries. It observes checkpoint callbacks without persisting state. Prefer the source wrapper to keep the pipeline topology unchanged. Use only one reporting path per logical source.

## Deployment

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix. For gRPC, add `lakecursor-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With that JAR an HTTP(S) endpoint can also negotiate Protobuf bodies. Keep credentials out of the address. Set the following variables in the Flink JobManager environment.

- For Basic Auth set `LAKECURSOR_BASIC_USER` and either `LAKECURSOR_BASIC_PASSWORD_FILE` pointing to a mounted UTF-8 secret or `LAKECURSOR_BASIC_PASSWORD`. Leave all three unset for an open deployment. Credentials stay out of job configuration and checkpoints.
- For an HTTP forward proxy set `LAKECURSOR_PROXY_URL=http://proxy.example.org:3128`. This applies only to Lakecursor requests and uses CONNECT for gRPC and HTTPS destinations. The client does not follow redirects or implement proxy authentication. Omit this setting to use JVM networking defaults.
- Restrict the endpoint and credentials to trusted jobs. Use TLS outside isolated local networks.

Build the thin reader from the repository with the shared `java/` and `apache-flink/common/` sources present. For the optional shared transport, run `mvn -f java/grpc/pom.xml package` from the repository root and add the resulting JAR to the same classpath.
