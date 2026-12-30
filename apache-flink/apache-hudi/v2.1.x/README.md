# Hudi on Flink 2.1

Use Java 17, Flink 2.1.3 and Hudi 1.2.1 (`hudi-flink2.1-bundle`). Use an unbounded Hudi Source V2 with table version 8 or later. Run `mvn package` in `apache-flink/apache-hudi/v2.1.x` and include `target/lakecursor-flink-hudi-2.1-<version>.jar` in the job.

## Attach to a streaming source

```java
import io.transductive.lakecursor.LakecursorHudiFlink;

var watched = LakecursorHudiFlink.wrap(hoodie, "lakecursor", "orders-flink");
var orders = env.fromSource(watched, watermarks, "Orders", rowType)
        .uid("orders-source");
```

Pass the existing `HoodieSource`, a Lakecursor endpoint reachable from the JobManager and a stable reader name. Preserve the existing UID, watermark strategy and row type. Hudi retains its readers and checkpoint serializers.

Both Flink lines share the [Hudi reporting and metadata options](../v2.0.x/README.md). Use the 2.1 JAR and bundle together. Run `mise run up` and `mise run smoke:hudi-flink-2.1` from the repository root for the Parquet and MiniCluster tests.
