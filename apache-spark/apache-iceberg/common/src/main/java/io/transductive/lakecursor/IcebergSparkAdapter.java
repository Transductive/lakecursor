package io.transductive.lakecursor;

import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.SparkSession;

import java.util.Map;

/** Connector-specific offsets and metadata for one Spark query run. */
final class IcebergSparkAdapter implements SparkObserver.BatchAdapter {
    static final String SOURCE = "org.apache.iceberg.spark.source.SparkMicroBatchStream@";
    private final SparkSession spark;
    private final LakecursorSpark.Config config;
    private final SparkReports reports;
    private IcebergProgress tracker;

    IcebergSparkAdapter(SparkSession spark, LakecursorSpark.Config config, long started, ReportTransport transport) {
        this.spark = spark;
        this.config = config;
        reports = new SparkReports(config, started, transport);
    }

    @Override public boolean advance(String start, String end, long time, Map<String, Object> metrics)
            throws Exception {
        var offset = IcebergProgress.Offset.parse(end);
        if (offset == null) return false;
        if (tracker == null) {
            tracker = new IcebergProgress(Spark3Util.loadIcebergTable(spark, config.table()),
                    reports, config.reportCheckpoints());
        }
        tracker.advance(IcebergProgress.Offset.parse(start), offset, time, metrics);
        return true;
    }
}
