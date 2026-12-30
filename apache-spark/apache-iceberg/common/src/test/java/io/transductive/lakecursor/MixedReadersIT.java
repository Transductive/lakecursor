package io.transductive.lakecursor;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "lakecursor.mixed", matches = ".+")
class MixedReadersIT {
    static final String ENGINE = "spark";
    private static final String TABLE = "local.db.table";
    private final Path dir = Path.of(System.getProperty("lakecursor.mixed"));
    private final String dataset = "smoke." + dir.getFileName();

    private LakecursorSpark watch(SparkSession spark, String name, boolean checkpoint) {
        return LakecursorSpark.watch(spark, new LakecursorSpark.Config(
                System.getenv().getOrDefault("LAKECURSOR_REPORT_ENDPOINT", System.getProperty("lakecursor.url")), name, TABLE, dataset, checkpoint));
    }

    private StreamingQuery start(SparkSession spark, String name, int files, long interval) throws Exception {
        return spark.readStream().format("iceberg")
                .option("streaming-max-files-per-micro-batch", Integer.toString(files)).load(TABLE)
                .writeStream().queryName(name).format("parquet")
                .option("path", dir.resolve(name + "-out").toString())
                .option("checkpointLocation", dir.resolve(name + "-checkpoint").toString())
                .trigger(Trigger.ProcessingTime(interval)).start();
    }

    @Test void twoQueriesOnSharedTable() throws Exception {
        run(Map.of("type", "hadoop", "warehouse", dir.resolve("wh").toUri().toString()));
    }

    private static void stopBetweenTriggers(StreamingQuery query, long deadline) throws Exception {
        // stop() interrupts an active S3 request, which Spark can report as a failed query.
        while (query.status().isTriggerActive()) {
            assertTrue(System.nanoTime() < deadline, "No idle trigger interval");
            assertFalse(query.awaitTermination(10));
        }
        query.stop();
        assertTrue(query.exception().isEmpty(), () -> query.exception().toString());
    }

    void run(Map<String, String> catalog) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(7);
        while (!Files.exists(dir.resolve("ready"))) {
            assertTrue(System.nanoTime() < deadline, "No shared Iceberg table");
            Thread.sleep(250);
        }
        var builder = SparkSession.builder().master("local[4]").appName("Shared Iceberg readers")
                .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog");
        catalog.forEach((key, value) -> builder.config("spark.sql.catalog.local." + key, value));
        var spark = builder.getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try (var fast = watch(spark, "spark-fast", true); var slow = watch(spark, "spark-audit", false)) {
            var a = start(spark, "spark-fast", 6, 500);
            var b = start(spark, "spark-audit", 2, 1100);
            while (!Files.exists(dir.resolve("stop"))) {
                assertTrue(System.nanoTime() < deadline, "Mixed smoke timed out");
                assertFalse(a.awaitTermination(100));
                assertFalse(b.awaitTermination(100));
            }
            stopBetweenTriggers(a, deadline);
            stopBetweenTriggers(b, deadline);
            assertTrue(Files.exists(dir.resolve("complete")));
            for (String query : new String[]{"spark-fast", "spark-audit"}) {
                var rows = spark.read().parquet(dir.resolve(query + "-out").toString());
                long expected = Integer.getInteger("lakecursor.snapshots", 10) * 12L;
                assertEquals(expected, rows.count());
                assertEquals(expected, rows.distinct().count());
                System.out.println(query + " verified " + expected + " distinct rows on " + dataset);
            }
        } finally {
            spark.stop();
        }
    }
}
