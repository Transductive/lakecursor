package io.transductive.lakecursor;

import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;
import java.util.Map;

/** Connector-specific offsets and metadata for one Spark query run. */
final class HudiSparkAdapter implements SparkObserver.BatchAdapter {
    static final String SOURCE = "org.apache.spark.sql.hudi.streaming.HoodieStreamSourceV2@";
    private final SparkSession spark;
    private final LakecursorHudiSpark.Config config;
    private final long started;
    private final ReportTransport transport;
    private HudiSparkReports reports;
    private HoodieTableMetaClient client;

    HudiSparkAdapter(SparkSession spark, LakecursorHudiSpark.Config config, long started, ReportTransport transport) {
        this.spark = spark;
        this.config = config;
        this.started = started;
        this.transport = transport;
    }

    static String offset(String raw) throws IOException {
        if (raw == null) return null;
        var json = HudiSparkReports.JSON.readTree(raw);
        String value = json.path("offsetCommitTime").textValue();
        return value != null && value.matches("[0-9]{17}") && !"00000000000000000".equals(value)
                ? value : null;
    }

    @Override public boolean advance(String start, String end, long time, Map<String, Object> metrics)
            throws Exception {
        String offset = offset(end);
        if (offset == null || offset.equals(offset(start))) return false;
        if (client == null) {
            var conf = new HadoopStorageConfiguration(spark.sparkContext().hadoopConfiguration());
            client = HoodieTableMetaClient.builder().setConf(conf).setBasePath(config.basePath()).build();
        }
        if (reports == null) {
            var resolved = config.dataset() == null
                    ? new LakecursorHudiSpark.Config(config.endpoint(), config.queryName(), config.basePath(),
                            HudiTimeline.dataset(client), config.reportCheckpoints())
                    : config;
            reports = new HudiSparkReports(resolved, started, transport);
        }
        return reports.advance(HudiTimeline.read(client), offset, time, metrics);
    }
}
