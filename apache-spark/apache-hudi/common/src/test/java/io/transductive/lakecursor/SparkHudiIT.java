package io.transductive.lakecursor;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class SparkHudiIT {
    private static final String QUERY = "spark-hudi";

    private final String dataset = "smoke.hudi_spark_" + UUID.randomUUID().toString().substring(0, 8);
    private final String url = System.getProperty("lakecursor.url", System.getenv().getOrDefault("LAKECURSOR_URL", ""));
    private final String endpoint = System.getenv().getOrDefault("LAKECURSOR_REPORT_ENDPOINT", url);
    private final boolean checkpoints = Boolean.parseBoolean(System.getProperty("lakecursor.checkpoints", "true"));
    private final CopyOnWriteArrayList<JsonNode> reports = new CopyOnWriteArrayList<>();

    @Test
    void plainWatchedPlainWithOneCheckpoint(@TempDir Path dir) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            try (exchange) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                reports.add(HudiSparkReports.JSON.readTree(body));
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        try (var spark = SparkSession.builder().master("local[2]").appName("Lakecursor Hudi Spark smoke")
                .config("spark.ui.enabled", "false")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
                .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
                .config("spark.sql.warehouse.dir", dir.resolve("wh").toString())
                .getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            String path = dir.resolve("orders").toString();
            append(spark, path, 0);
            drain(spark, path, dir);
            append(spark, path, 1);
            append(spark, path, 2);
            var client = HoodieTableMetaClient.builder().setBasePath(path)
                    .setConf(new HadoopStorageConfiguration(spark.sparkContext().hadoopConfiguration())).build();
            var timeline = HudiTimeline.read(client);
            assertEquals(3, timeline.revisions().size());
            assertTrue(reports.isEmpty());
            String head = timeline.head();
            System.out.println("Hudi Spark reading " + dataset + " through " + head);
            String local = "http://127.0.0.1:" + server.getAddress().getPort();
            // The auto-detaching load handle feeds the local wire assertions.
            try (var deployed = endpoint.isBlank() ? null : LakecursorHudiSpark.watch(spark,
                         new LakecursorHudiSpark.Config(endpoint, QUERY, path, dataset, checkpoints))) {
                drain(spark, path, dir, local);
                long deadline = System.nanoTime() + 12_000_000_000L;
                while (reports.size() < (checkpoints ? 5 : 4)) {
                    if (System.nanoTime() > deadline) fail("Missing Hudi Spark reports: " + reports);
                    Thread.sleep(50);
                }
            }
            assertEquals(timeline.revisions().stream().toList(), reports.stream().limit(3)
                    .map(e -> e.required("revision").asText()).toList());
            assertTrue(reports.get(2).required("observed_head").asBoolean());
            assertEquals(timeline.revisions().lower(head), reports.get(2).required("parent").asText());
            assertTrue(reports.stream().allMatch(e -> e.required("engine").asText().equals("Spark")
                    && e.required("format").asText().equals("Hudi") && !e.toString().contains(path)));
            var processed = reports.get(3);
            assertEquals("consumer.processed", processed.required("type").asText());
            assertEquals(head, processed.required("revision").asText());
            var batch = processed.required("spark_batch");
            assertEquals(spark.version(), batch.required("engine_version").asText());
            assertEquals(head, batch.required("revision").asText());
            assertEquals(12, batch.required("input_rows").asLong());
            assertFalse(batch.has("file_position"));
            if (checkpoints) {
                assertEquals("consumer.checkpoint", reports.get(4).required("type").asText());
                assertEquals(head, reports.get(4).required("revision").asText());
            }
            assertTrue(reports.stream().allMatch(e -> HudiTimeline.dataset(client).equals(e.required("dataset").asText())));
            append(spark, path, 3);
            drain(spark, path, dir);
            assertEquals(checkpoints ? 5 : 4, reports.size());
            if (!url.isBlank()) {
                var view = HudiSparkReports.JSON.readTree(new ReportHttp(url).overview());
                JsonNode reader = null;
                for (var r : view.required("consumers")) if (dataset.equals(r.path("dataset").asText())) reader = r;
                assertNotNull(reader);
                assertEquals(spark.version(), reader.at("/spark_batch/engine_version").asText());
                assertEquals(head, reader.required("processed").asText());
                assertEquals(checkpoints ? head : "", reader.required("checkpoint").asText());
                assertEquals(0, reader.at("/lag/revisions").asInt(-1));
                assertEquals(12, reader.at("/spark_batch/input_rows").asInt(-1));
            }
            var output = spark.read().parquet(dir.resolve("out").toString());
            assertEquals(24, output.count());
            assertEquals(24, output.distinct().count());
        } finally {
            server.stop(0);
        }
    }

    private static void append(SparkSession spark, String path, int batch) {
        spark.range(batch * 6L, batch * 6L + 6, 1, 1).selectExpr("cast(id as string) as key", "id")
                .write().format("hudi").mode("append")
                .option("hoodie.table.name", "orders")
                .option("hoodie.datasource.write.recordkey.field", "key")
                .option("hoodie.datasource.write.precombine.field", "id")
                .option("hoodie.datasource.write.keygenerator.class", "org.apache.hudi.keygen.NonpartitionedKeyGenerator")
                .option("hoodie.datasource.write.operation", "insert")
                .option("hoodie.insert.shuffle.parallelism", "1")
                .option("hoodie.metadata.enable", "false")
                .option("hoodie.embed.timeline.server", "false")
                .save(path);
    }

    private static void drain(SparkSession spark, String path, Path dir) throws Exception {
        drain(spark, path, dir, null);
    }

    private static void drain(SparkSession spark, String path, Path dir, String local) throws Exception {
        var reader = spark.readStream().format("hudi")
                .option("hoodie.datasource.read.streaming.startOffset", "earliest");
        boolean durable = Boolean.parseBoolean(System.getProperty("lakecursor.checkpoints", "true"));
        var orders = local == null ? reader.load(path) : LakecursorHudiSpark.watch(reader, local, QUERY, null, durable).load(path);
        assertSame(spark, orders.sparkSession());
        var query = orders
                .select("id").writeStream().queryName(QUERY).format("parquet")
                .option("path", dir.resolve("out").toString())
                .option("checkpointLocation", dir.resolve("checkpoint").toString())
                .trigger(Trigger.ProcessingTime(500)).start();
        try {
            query.processAllAvailable();
        } finally {
            query.stop();
        }
    }
}
