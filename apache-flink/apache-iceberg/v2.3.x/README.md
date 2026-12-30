# Iceberg on Flink 2.3

Use Java 17, Flink 2.3.1 and Iceberg 1.12.0 (`iceberg-flink-runtime-2.3`). The job supplies the engine and connector. Run `mvn package` in `apache-flink/apache-iceberg/v2.3.x` and add `target/lakecursor-flink-iceberg-2.3-<version>.jar` to the job.

## Attach to a streaming source

```java
import io.transductive.lakecursor.LakecursorIceberg;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.iceberg.flink.FlinkSchemaUtil;

var watched = LakecursorIceberg.wrap(iceberg, "lakecursor", "orders-rollup");
var rows = env.fromSource(watched, WatermarkStrategy.noWatermarks(), "Orders",
        InternalTypeInfo.of(FlinkSchemaUtil.convert(schema))).uid("orders-source");
```

Pass an existing streaming `IcebergSource`, a Lakecursor endpoint reachable from the JobManager and a stable reader name. Preserve your projected schema, watermark strategy and existing UID. Iceberg retains its own split and enumerator serializers.

All Flink lines share the [same reporting and restore behavior](../v2.0.x/README.md). Use the 2.3 JAR and runtime together. From the repository root, run `mise run up` and `mise run smoke:flink-2.3` to exercise worker assignments, checkpointing and native savepoint restores on 2.3.
