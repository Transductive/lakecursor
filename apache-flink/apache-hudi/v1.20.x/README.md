# Lakecursor for Hudi on Apache Flink

Use this add-on when you already build a streaming `HoodieSource<T>` with the Flink DataStream API. It targets Java 17, Flink 1.20.6 and Apache Hudi 1.2.1 with table version 8 or newer. The job supplies Flink, Hadoop and `hudi-flink1.20-bundle`.

## Attach to a streaming source

The reader JAR sends JSON over HTTP(S). `lakecursor` means `http://lakecursor:7878/`. A URL such as `https://metrics.example.org/lakecursor/` preserves the gateway prefix. For gRPC, add `lakecursor-grpc-<version>.jar` alongside the reader JAR and use `grpc://lakecursor:50051` or `grpcs://metrics.example.org` (TLS, port 443). With that JAR an HTTP(S) endpoint can also negotiate Protobuf bodies.

Run `mvn -f apache-flink/apache-hudi/v1.20.x/pom.xml package` from the Lakecursor checkout. Include `apache-flink/apache-hudi/v1.20.x/target/lakecursor-flink-hudi-1.20-0.0.2.jar` in the job. Keep the existing source UID, type information and watermark strategy.

Pass the existing unbounded `HoodieSource<RowData>`, the Lakecursor endpoint and a stable reader name. The wrapper reuses Hudi's metadata client, native enumerator, readers and serializers.

```java
import io.transductive.lakecursor.LakecursorHudiFlink;

var watched = LakecursorHudiFlink.wrap(hoodie, "lakecursor", "orders-flink");
var orders = env.fromSource(watched, watermarks, "Orders", rowType)
        .uid("orders-source");
```

The default dataset is Hudi's `database.table` or the table name when no database is recorded. Use an alias to distinguish catalogs or align with a Spark reader.

```java
var config = new LakecursorHudiFlink.Config("lakecursor", "prod.sales.orders", "orders-flink");
var watched = LakecursorHudiFlink.wrap(hoodie, config);
```

Hudi 1.2.1 stores the metadata client in a private field. If read-only access fails, the short forms log a warning and return the original source. To avoid reflection, use `LakecursorHudiFlink.wrap(hoodie, metaClient, config)` with the same client used to build the source.

This wrapper targets [Hudi Source V2](https://hudi.apache.org/docs/reading_tables_streaming_reads/), the opt-in FLIP-27 source. The legacy SourceFunction, bounded scans and sources constructed inside Flink SQL are outside this integration. Enabling `read.source-v2.enabled` in a SQL query by itself does not register Lakecursor. Switching an existing legacy job to V2 is a separate connector migration.

Set Basic credentials and any HTTP forward proxy on the JobManager using the [deployment guide](../../../deploy/README.md). Source workers require no Lakecursor endpoint access. Replace `watched` with `hoodie` and remove the JAR to detach. The same Hudi readers and serializers handle splits and checkpoint state in either case.

## Read the positions

Hudi can include several writes in one discovery batch. The coordinator uses the batch's completion-time offset, distinct from its requested instant. For example, if an earlier write finishes late, completion order can differ from the order in which writes began.

- **Head** comes from the active Hudi write timeline. On a nonempty discovery, a background worker refreshes table metadata and reports up to 100 recent write boundaries in completion order. Writes completed in the same millisecond share a boundary. The first visible write can have an unknown predecessor.
- **Report size** defaults to 1 MiB on the server. If a worker list exceeds the configured limit, the reporter retries with the pointer and aggregate counts. Above 1,024 workers it sends only counts.
- **In progress** shows assignment and completion counts for the oldest open batch. Worker numbers belong to the current execution. Files, paths, rows and credentials stay out of events.
- **Processed** advances after Hudi readers acknowledge every split of the batch and all earlier batches. Idle polls, empty discoveries and assignments alone never advance it.
- **Checkpoint** shows the processed boundary captured at a barrier once Flink confirms the checkpoint. Without checkpointing, this position stays absent.

The wrapper checks requested and completion instants against active writes. For archived-only reads, Hudi may supply a newer file selection threshold. Lakecursor withholds unverified positions. It also omits byte and record counts because the number of consumed splits cannot establish those totals. Lag counts write boundaries, including any the job filters out.

Reports use a bounded background queue. Overload or a metadata or network outage can leave gaps. The job keeps reading. After a restart, the coordinator starts a new execution and reports only work it can confirm from fresh observations.

## Exercise the MiniCluster

Start a disposable Lakecursor server on `http://127.0.0.1:7878/` or set `LAKECURSOR_URL` to a reachable test deployment. Run the following from the checkout.

```sh
mvn -f apache-flink/apache-hudi/v1.20.x/pom.xml -Psmoke verify
```

Open the printed `smoke.hudi_flink_*` dataset. Two Flink readers consume two batches of two splits each and print the records. The test checks that processing and checkpoint lag move from one write behind to zero. It runs the Hudi continuous enumerator, split assigner, reader and serializers against a temporary Hudi timeline. Discovery batches, timeline entries and records are deterministic fixtures. A second test writes a real copy-on-write table using Hudi's Flink sink, reads its Parquet rows through the native Source V2 wrapper, and compares the reported processing and checkpoint positions with the completed write on disk. It then restores a savepoint with the native Hudi source alone and checks that two new rows arrive without duplicating the original two.

Run `mvn -f apache-flink/apache-hudi/v1.20.x/pom.xml test` for standalone tests of assignment, out-of-order completion, reassignment and recovery.
