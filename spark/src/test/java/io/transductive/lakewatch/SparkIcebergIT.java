package io.transductive.lakewatch;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class SparkIcebergIT {
    private static final String TABLE = "local.db.orders";
    private static final String QUERY = "spark-iceberg";
    private final String dataset = "smoke.spark_" + UUID.randomUUID().toString().substring(0, 8);
    private final String url = System.getProperty("lakewatch.url", "");
    private final boolean checkpoints = Boolean.parseBoolean(System.getProperty("lakewatch.checkpoints", "true"));
    private final CopyOnWriteArrayList<JsonNode> reports = new CopyOnWriteArrayList<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    @Test
    void plainWatchedPlainWithOneCheckpoint(@TempDir Path dir) throws Exception {
        var spark = SparkSession.builder().master("local[2]").appName("Lakewatch Spark smoke")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
                .config("spark.sql.catalog.local.type", "hadoop")
                .config("spark.sql.catalog.local.warehouse", dir.resolve("wh").toUri().toString())
                .getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            try (exchange) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                int code = 200;
                if (!url.isBlank()) {
                    var request = HttpRequest.newBuilder(URI.create(url + "/api/v1/events"))
                            .header("Content-Type", "application/json").timeout(Duration.ofSeconds(3))
                            .POST(HttpRequest.BodyPublishers.ofByteArray(body)).build();
                    try {
                        code = http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        code = 503;
                    }
                }
                if (code / 100 == 2) reports.add(SparkReports.JSON.readTree(body));
                exchange.sendResponseHeaders(code, -1);
            }
        });
        server.start();
        try {
            spark.sql("CREATE NAMESPACE local.db");
            spark.sql("CREATE TABLE " + TABLE + " (id BIGINT) USING iceberg "
                    + "TBLPROPERTIES ('write.distribution-mode'='none')");
            append(spark, 0);
            drain(spark, dir);
            assertTrue(reports.isEmpty());
            String middle = append(spark, 1);
            String head = append(spark, 2);
            System.out.println("Spark reading " + dataset + " through " + head);
            var config = new LakewatchSpark.Config("http://127.0.0.1:" + server.getAddress().getPort(),
                    QUERY, TABLE, dataset, checkpoints);
            try (var observer = LakewatchSpark.watch(spark, config)) {
                drain(spark, dir);
                String finalKind = checkpoints ? "consumer.checkpoint" : "consumer.processed";
                await(() -> reports.stream().anyMatch(e -> e.path("type").asText().equals(finalKind)
                        && e.path("revision").asText().equals(head)));
            }
            var partial = reports.stream().filter(e -> middle.equals(e.path("current").asText()))
                    .findFirst().orElseThrow();
            var batch = partial.required("spark_batch");
            assertEquals(1, batch.required("file_position").asInt());
            assertEquals(3, batch.required("added_files").asInt());
            assertEquals(2, batch.required("input_rows").asLong());
            assertTrue(batch.required("duration_ms").asLong() >= 0);
            assertFalse(partial.has("split_progress"));
            assertTrue(reports.stream().anyMatch(e -> e.path("observed_head").asBoolean()
                    && head.equals(e.path("revision").asText())));
            var processed = reports.stream().filter(e -> e.path("type").asText().equals("consumer.processed"))
                    .map(e -> e.required("revision").asText()).toList();
            assertEquals(java.util.List.of(middle, head), processed);
            assertEquals(checkpoints, reports.stream().anyMatch(e ->
                    "consumer.checkpoint".equals(e.path("type").asText())));
            assertTrue(reports.stream().anyMatch(e -> e.path("current").asText().equals(head)
                    && e.at("/spark_batch/file_position").asInt(-1) == 0));
            assertTrue(reports.stream().allMatch(e -> e.required("engine").asText().equals("Spark")));
            assertTrue(reports.stream().noneMatch(e -> e.toString().contains(dir.toString())));
            int attached = reports.size();
            append(spark, 3);
            drain(spark, dir);
            assertEquals(attached, reports.size());
            var result = spark.read().parquet(dir.resolve("out").toString());
            assertEquals(24, result.count());
            assertEquals(24, result.distinct().count());
            if (!url.isBlank()) {
                var request = HttpRequest.newBuilder(URI.create(url + "/api/v1/overview"))
                        .timeout(Duration.ofSeconds(3)).build();
                var view = SparkReports.JSON.readTree(http.send(request, HttpResponse.BodyHandlers.ofString()).body());
                JsonNode row = null;
                for (var r : view.required("consumers")) if (r.path("dataset").asText().equals(dataset)) row = r;
                assertNotNull(row);
                assertEquals(head, row.required("processed").asText());
                assertEquals(checkpoints ? head : "", row.required("checkpoint").asText());
                assertEquals(!checkpoints, row.required("checkpoint_lag").isNull());
                assertEquals(0, row.at("/lag/revisions").asInt(-1));
                assertEquals(3, row.at("/spark_batch/file_position").asInt(-1));
            }
            System.out.println("Spark plain -> watched -> plain, 24 distinct rows, no callbacks after removal");
        } finally {
            server.stop(0);
            spark.stop();
        }
    }

    private static String append(SparkSession spark, int batch) throws Exception {
        spark.range(batch * 6L, batch * 6L + 6, 1, 3).writeTo(TABLE).append();
        var snapshot = Spark3Util.loadIcebergTable(spark, TABLE).currentSnapshot();
        assertEquals("3", snapshot.summary().get("added-data-files"));
        return Long.toString(snapshot.snapshotId());
    }

    private static void drain(SparkSession spark, Path dir) throws Exception {
        var query = spark.readStream().format("iceberg")
                .option("streaming-max-files-per-micro-batch", "1").load(TABLE)
                .writeStream().queryName(QUERY).format("parquet")
                .option("path", dir.resolve("out").toString())
                .option("checkpointLocation", dir.resolve("checkpoint").toString())
                .trigger(Trigger.ProcessingTime(250)).start();
        try {
            query.processAllAvailable();
            System.out.println("Drained through Spark batch " + query.lastProgress().batchId());
        } finally {
            query.stop();
        }
    }

    private void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail("Missing Spark report. Received " + reports);
            Thread.sleep(50);
        }
    }
}
