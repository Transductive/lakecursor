package io.transductive.lakecursor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.delta.DeltaLog;

import java.io.IOException;
import java.util.Map;

/** All connector-specific metadata access stays on the reporting worker. */
final class DeltaSparkAdapter implements SparkObserver.BatchAdapter {
    static final ObjectMapper JSON = new ObjectMapper();
    private final SparkSession spark;
    private final LakecursorDeltaSpark.Config config;
    private final long started;
    private final ReportTransport transport;
    private DeltaSparkReports reports;
    private String tableId;

    DeltaSparkAdapter(SparkSession spark, LakecursorDeltaSpark.Config config, long started, ReportTransport transport) {
        this.spark = spark;
        this.config = config;
        this.started = started;
        this.transport = transport;
    }

    record Boundary(String tableId, long through) {}

    private static boolean isLong(JsonNode node) {
        return node.isIntegralNumber() && node.canConvertToLong();
    }

    // Delta 4.5 writes a V1 base offset for the NEXT version after END_INDEX.
    // Positive file offsets, initial snapshot fragments and V3 schema barriers
    // cannot prove a complete version. Never treat the file index as a row count.
    static Boundary boundary(String raw) throws IOException {
        if (raw == null) return null;
        var node = JSON.readTree(raw);
        var format = node.path("sourceVersion");
        var initial = node.path("isStartingVersion");
        var version = node.path("reservoirVersion");
        var index = node.path("index");
        String id = node.path("reservoirId").textValue();
        if (!isLong(format) || format.longValue() != 1 || id == null || id.isBlank()
                || !initial.isBoolean() || initial.booleanValue()
                || !isLong(index) || index.longValue() != -1
                || !isLong(version) || version.longValue() <= 0) return null;
        return new Boundary(id, version.longValue() - 1);
    }

    @Override public boolean advance(String start, String end, long time, Map<String, Object> metrics)
            throws IOException {
        var offset = boundary(end);
        if (offset == null || (tableId != null && !tableId.equals(offset.tableId()))) return false;
        // Read the snapshot already cached by this source. Keep the table ID and
        // version from the same snapshot even if a concurrent commit arrives.
        var snapshot = DeltaLog.forTable(spark, config.basePath()).unsafeVolatileSnapshot();
        if (!offset.tableId().equals(snapshot.metadata().id()) || offset.through() > snapshot.version()) return false;
        if (reports == null) {
            tableId = offset.tableId();
            String dataset = config.dataset() == null ? "delta:" + tableId : config.dataset();
            var identity = new ReaderReport.Identity(dataset, config.queryName(), "main", null,
                    "Spark", "Delta Lake", started);
            reports = new DeltaSparkReports(identity, transport, config.reportCheckpoints());
        }
        return reports.advance(offset.through(), snapshot.version(), time, metrics);
    }
}
