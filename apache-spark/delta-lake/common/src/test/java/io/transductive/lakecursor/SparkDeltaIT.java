package io.transductive.lakecursor;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class SparkDeltaIT {
    private static final String QUERY = "spark-delta";
    private final String dataset = "smoke.delta_spark_" + UUID.randomUUID().toString().substring(0, 8);
    private final String url = System.getProperty("lakecursor.url", System.getenv().getOrDefault("LAKECURSOR_URL", ""));
    private final String endpoint = System.getenv().getOrDefault("LAKECURSOR_REPORT_ENDPOINT", url);
    private final boolean durable = Boolean.parseBoolean(System.getProperty("lakecursor.checkpoints", "true"));
    private final List<JsonNode> reports = new CopyOnWriteArrayList<>();

    @Test void changeFeedWithNativeRestarts(@TempDir Path dir) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            try (exchange) {
                reports.add(DeltaSparkAdapter.JSON.readTree(exchange.getRequestBody()));
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        String local = "http://127.0.0.1:" + server.getAddress().getPort();
        String path = dir.resolve("orders").toString();
        try (var spark = SparkSession.builder().master("local[2]").appName("Lakecursor Delta Spark smoke")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.databricks.delta.snapshotPartitions", "2")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .config("spark.sql.warehouse.dir", dir.resolve("wh").toString())
                .getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            spark.range(4).repartition(2).write().format("delta")
                    .option("delta.enableChangeDataFeed", "true").save(path);
            // Split the initial snapshot across two batches. Only its last batch completes v0.
            drain(spark, dir, local, null, "0");
            assertEquals(List.of("0"), revisions("consumer.processed"));
            assertEquals(1, reports.get(1).at("/spark_batch/batch_id").asLong(-1));
            assertEquals(2, reports.get(1).at("/spark_batch/input_rows").asLong(-1));
            assertTrue(reports.get(0).path("root").asBoolean());
            assertTrue(reports.get(0).path("dataset").asText().startsWith("delta:"));
            assertTrue(reports.stream().noneMatch(e -> e.toString().contains(path)));
            assertTrue(revisions("consumer.checkpoint").isEmpty());
            reports.clear();

            // Remove the observer, then add it back to the same native checkpoint.
            spark.range(4, 5).write().format("delta").mode("append").save(path);
            drain(spark, dir, null, null, null);
            assertTrue(reports.isEmpty());
            spark.sql("UPDATE delta.`" + path + "` SET id = id + 10 WHERE id = 1");
            spark.sql("DELETE FROM delta.`" + path + "` WHERE id = 2");
            try (var deployed = endpoint.isBlank() ? null : LakecursorDeltaSpark.watch(spark,
                    new LakecursorDeltaSpark.Config(endpoint, QUERY, path, dataset, durable))) {
                drain(spark, dir, local, dataset, "3");
            }
            assertEquals(List.of("0", "1", "2", "3"), revisions("revision.observed"));
            assertEquals(List.of("2", "3"), revisions("consumer.processed"));
            assertEquals(durable ? List.of("2", "3") : List.of(), revisions("consumer.checkpoint"));
            assertTrue(reports.get(3).required("observed_head").asBoolean());
            assertEquals("2", reports.get(3).required("parent").asText());
            for (var event : reports) {
                assertEquals("Delta Lake", event.required("format").asText());
                assertEquals(dataset, event.required("dataset").asText());
                if (!event.has("spark_batch")) continue;
                var batch = event.required("spark_batch");
                assertEquals(spark.version(), batch.required("engine_version").asText());
                assertEquals(event.required("revision"), batch.required("revision"));
                assertFalse(batch.has("file_position"));
                assertEquals(batch.path("revision").asText().equals("2") ? 2 : 1, batch.required("input_rows").asLong());
            }
            int count = reports.size();
            spark.range(5, 6).write().format("delta").mode("append").save(path);
            drain(spark, dir, null, null, null);
            assertEquals(count, reports.size());
            var rows = spark.read().parquet(dir.resolve("out").toString())
                    .selectExpr("concat(_commit_version, ':', _change_type, ':', id) AS change")
                    .orderBy("change").collectAsList().stream().map(row -> row.getString(0)).toList();
            assertEquals(List.of("0:insert:0", "0:insert:1", "0:insert:2", "0:insert:3", "1:insert:4",
                    "2:update_postimage:11", "2:update_preimage:1", "3:delete:2", "4:insert:5"), rows);
            if (!url.isBlank()) {
                var view = DeltaSparkAdapter.JSON.readTree(new ReportHttp(url).overview());
                JsonNode reader = null;
                for (var r : view.required("consumers")) if (dataset.equals(r.path("dataset").asText())) reader = r;
                assertNotNull(reader);
                assertEquals("3", reader.required("processed").asText());
                assertEquals(durable ? "3" : "", reader.required("checkpoint").asText());
                assertEquals(0, reader.at("/lag/revisions").asInt(-1));
                assertEquals(spark.version(), reader.at("/spark_batch/engine_version").asText());
            }
            System.out.println("Verified Delta CDF " + dataset + " through version 3 and plain restore through 4");
        } finally {
            server.stop(0);
        }
    }

    private List<String> revisions(String type) {
        return reports.stream().filter(e -> type.equals(e.path("type").asText()))
                .map(e -> e.required("revision").asText()).toList();
    }

    private void drain(SparkSession spark, Path dir, String local, String alias, String expected) throws Exception {
        var reader = spark.readStream().format("delta").option("readChangeFeed", "true")
                .option("maxFilesPerTrigger", "1");
        try (var watched = local == null ? null : LakecursorDeltaSpark.watch(reader, local, QUERY, alias,
                alias != null && durable)) {
            String path = dir.resolve("orders").toString();
            var frame = watched == null ? reader.load(path) : watched.load(path);
            assertSame(spark, frame.sparkSession());
            var query = frame.writeStream().format("parquet").queryName(QUERY)
                    .option("path", dir.resolve("out").toString())
                    .option("checkpointLocation", dir.resolve("check").toString())
                    .trigger(Trigger.AvailableNow()).start();
            query.awaitTermination();
            if (watched == null) return;
            long deadline = System.nanoTime() + 12_000_000_000L;
            String kind = alias != null && durable ? "consumer.checkpoint" : "consumer.processed";
            while (!revisions(kind).contains(expected)) {
                if (System.nanoTime() > deadline) fail("Missing Delta Spark reports: " + reports);
                Thread.sleep(50);
            }
        }
    }
}
