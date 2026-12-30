package io.transductive.lakecursor;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Exercise the v1 metadata contract against a disposable catalog. The test explicitly
 * reports confirmed expirations and branch changes. The streaming listener never runs maintenance. */
class MaintenanceIT {
    private final String dataset = "smoke.maintenance_" + UUID.randomUUID().toString().substring(0, 8);
    private ReportHttp http;

    private void report(String type, String branch, long snapshot, Map<String, Object> fields) throws IOException {
        var event = new HashMap<>(fields);
        event.put("event_id", UUID.randomUUID().toString());
        event.put("dataset", dataset);
        event.put("type", type);
        event.put("reference", branch);
        event.put("revision", Long.toString(snapshot));
        event.put("format", "Iceberg");
        assertEquals(200, http.post(SparkReports.JSON.writeValueAsBytes(event)));
    }

    private void observe(String branch, Snapshot s) throws IOException {
        var fields = new HashMap<String, Object>();
        if (s.parentId() == null) fields.put("root", true);
        else fields.put("parent", s.parentId().toString());
        fields.put("observed_head", true);
        fields.put("operation", s.operation());
        fields.put("committed_at_ms", s.timestampMillis());
        fields.put("bytes", Long.parseLong(s.summary().get("added-files-size")));
        fields.put("records", Long.parseLong(s.summary().get("added-records")));
        report("revision.observed", branch, s.snapshotId(), fields);
    }

    @Test void rewriteForkExpire(@TempDir Path dir) throws Exception {
        String url = System.getProperty("lakecursor.url", System.getenv().getOrDefault("LAKECURSOR_URL", ""));
        Assumptions.assumeFalse(url.isBlank(), "Requires a running Lakecursor backend");
        http = new ReportHttp(url);
        var spark = SparkSession.builder().master("local[2]").appName("Lakecursor metadata test")
                .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
                .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.local.type", "hadoop")
                .config("spark.sql.catalog.local.warehouse", dir.resolve("wh").toUri().toString())
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            String name = "local.db.events";
            spark.sql("CREATE NAMESPACE local.db");
            spark.sql("CREATE TABLE " + name + " (id BIGINT) USING iceberg TBLPROPERTIES ('write.distribution-mode'='none')");
            spark.range(0, 24, 1, 6).writeTo(name).append();
            var table = Spark3Util.loadIcebergTable(spark, name);
            var root = table.currentSnapshot();
            observe("main", root);
            report("consumer.checkpoint", "main", root.snapshotId(), Map.of("consumer", "before-rewrite"));
            report("consumer.processed", "main", root.snapshotId(), Map.of("consumer", "before-rewrite"));
            table.manageSnapshots().createBranch("audit", root.snapshotId()).commit();
            spark.range(24, 27).writeTo(name + ".branch_audit").append();
            table.refresh();
            var fork = table.snapshot("audit");
            assertNotEquals(root.snapshotId(), fork.snapshotId());
            observe("audit", fork);
            report("consumer.processed", "main", fork.snapshotId(), Map.of("consumer", "off-branch"));
            spark.sql("CALL local.system.rewrite_data_files(table => 'db.events', options => map('rewrite-all','true'))").collect();
            table.refresh();
            var compacted = table.currentSnapshot();
            assertEquals("replace", compacted.operation());
            assertEquals(24, spark.table(name).count());
            observe("main", compacted);
            table.manageSnapshots().createTag("compacted", compacted.snapshotId()).commit();
            report("reference.updated", "compacted", compacted.snapshotId(), Map.of("reference_type", "tag"));
            spark.range(24, 29).writeTo(name).append();
            table.refresh();
            var head = table.currentSnapshot();
            observe("main", head);
            table.expireSnapshots().expireSnapshotId(root.snapshotId()).cleanExpiredFiles(false).commit();
            table.refresh();
            assertNull(table.snapshot(root.snapshotId()));
            report("revision.expired", "main", root.snapshotId(), Map.of());
            int matched = 0;
            for (var row : SparkReports.JSON.readTree(http.overview()).required("consumers")) {
                if (!dataset.equals(row.required("dataset").asText())) continue;
                matched++;
                if ("before-rewrite".equals(row.required("name").asText())) {
                    assertTrue(row.required("checkpoint_expired").asBoolean());
                    assertEquals(2, row.at("/lag/revisions").asInt(-1));
                    assertEquals(5, row.at("/lag/records").asInt(-1));
                    assertEquals(Long.parseLong(head.summary().get("added-files-size")), row.at("/lag/bytes").asLong(-1));
                } else {
                    assertTrue(row.at("/lag/diverged").asBoolean());
                    assertTrue(row.at("/lag/bytes").isNull());
                }
            }
            assertEquals(2, matched);
            System.out.println("Verified real rewrite, branch, tag and expiration on " + dataset);
        } finally {
            spark.stop();
        }
    }
}
