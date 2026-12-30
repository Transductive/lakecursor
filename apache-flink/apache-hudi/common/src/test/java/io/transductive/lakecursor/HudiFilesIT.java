package io.transductive.lakecursor;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.streaming.api.transformations.SourceTransformation;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.source.HoodieSource;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.util.HoodiePipeline;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** No synthetic splits or instants. Both sides use the bundled Hudi connector. */
class HudiFilesIT {
    private static HoodiePipeline.Builder orders(Path path) {
        return HoodiePipeline.builder(path.getFileName().toString()).column("id STRING").column("ts BIGINT").pk("id")
                .option("path", path.toString()).option("table.type", "COPY_ON_WRITE")
                .option("write.tasks", "1").option("metadata.enabled", "false");
    }

    private static StreamExecutionEnvironment environment() {
        return StreamExecutionEnvironment.createLocalEnvironment(1,
                new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none"));
    }

    private static InternalTypeInfo<RowData> rowType() {
        return InternalTypeInfo.of(RowType.of(new org.apache.flink.table.types.logical.LogicalType[]{
                VarCharType.STRING_TYPE, new BigIntType()}, new String[]{"id", "ts"}));
    }

    private static void write(Path path, String first, String second) throws Exception {
        var env = environment();
        List<RowData> rows = List.of(GenericRowData.of(StringData.fromString(first), 1L),
                GenericRowData.of(StringData.fromString(second), 2L));
        orders(path).option("write.operation", "insert").sink(env.fromData(rows, rowType()), true);
        env.execute("Write Hudi Parquet");
    }

    @SuppressWarnings("unchecked")
    private static HoodieSource<RowData> source(StreamExecutionEnvironment env, Path path) {
        var stream = orders(path).option("read.streaming.enabled", "true")
                .option("read.start-commit", "earliest").option("read.source-v2.enabled", "true")
                .option("read.streaming.check-interval", "1").option("read.tasks", "1").source(env);
        var transformation = (SourceTransformation<RowData, ?, ?>) stream.getTransformation();
        return (HoodieSource<RowData>) transformation.getSource();
    }

    private static void consume(StreamExecutionEnvironment env, Source<RowData, ?, ?> source, String output) {
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "orders", rowType())
                .uid("orders").sinkTo(init -> new SinkWriter<RowData>() {
                    @Override public void write(RowData row, Context context) throws java.io.IOException {
                        Files.writeString(Path.of(output), row.getString(0) + "\n",
                                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                    }
                    @Override public void flush(boolean endOfInput) {}
                    @Override public void close() {}
                }).uid("received").setParallelism(1);
    }

    @Test @Timeout(150)
    void readsParquetAndReportsActualCompletionTime(@TempDir Path dir) throws Exception {
        Path path = dir.resolve("hudi_files_" + java.util.UUID.randomUUID().toString().substring(0, 8));
        write(path, "order-a", "order-b");
        try (var files = Files.walk(path)) {
            assertTrue(files.anyMatch(file -> file.toString().endsWith(".parquet")));
        }
        var table = HoodieTableMetaClient.builder().setConf(new HadoopStorageConfiguration(true))
                .setBasePath(path.toString()).build();
        String head = HudiTimeline.read(table).head();
        assertNotNull(head);
        var env = environment();
        env.enableCheckpointing(500);
        var nativeSource = source(env, path);
        String dataset = HudiTimeline.dataset(table);
        assertTrue(dataset.endsWith(path.getFileName().toString()));
        String endpoint = System.getProperty("lakecursor.url",
                System.getenv().getOrDefault("LAKECURSOR_URL", "http://127.0.0.1:7878"));
        var http = new ReportHttp(endpoint);
        var source = LakecursorHudiFlink.wrap(nativeSource,
                System.getenv().getOrDefault("LAKECURSOR_REPORT_ENDPOINT", endpoint), "orders-files");
        assertInstanceOf(LakecursorHudiFlink.class, source);
        String output = dir.resolve("received.txt").toString();
        consume(env, source, output);
        var json = new ObjectMapper();
        String point = null;
        var job = env.executeAsync("Read Hudi Parquet");
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
            while (point == null && System.nanoTime() < deadline) {
                if (job.getJobStatus().get().isGloballyTerminalState()) {
                    job.getJobExecutionResult().get();
                    fail("Streaming source ended early");
                }
                for (var reader : json.readTree(http.overview()).required("consumers")) {
                    if (!dataset.equals(reader.path("dataset").asText())
                            || !"orders-files".equals(reader.path("name").asText())
                            || !head.equals(reader.path("checkpoint").asText())) continue;
                    assertEquals(head, reader.required("head").asText());
                    assertEquals(head, reader.required("processed").asText());
                    assertEquals(0, reader.at("/lag/revisions").asInt(-1));
                    assertEquals(0, reader.at("/checkpoint_lag/revisions").asInt(-1));
                    assertEquals(List.of("order-a", "order-b"), Files.readAllLines(Path.of(output)).stream().sorted().toList());
                    System.out.println(dataset + " read two Parquet rows and checkpointed " + head);
                    point = job.stopWithSavepoint(false, dir.resolve("savepoints").toUri().toString(),
                            SavepointFormatType.CANONICAL).get(30, TimeUnit.SECONDS);
                    break;
                }
                Thread.sleep(100);
            }
            assertNotNull(point, "Missing Hudi completion " + head);
        } finally {
            if (point == null) job.cancel().get(10, TimeUnit.SECONDS);
        }

        // Keep both UIDs and remove the wrapper. Only new rows may reach the sink.
        write(path, "order-c", "order-d");
        var config = new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        SavepointRestoreSettings.toConfiguration(SavepointRestoreSettings.forPath(point), config);
        var plain = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        plain.enableCheckpointing(500);
        consume(plain, source(plain, path), output);
        var resumed = plain.executeAsync("Native Hudi restore");
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (Files.readAllLines(Path.of(output)).size() < 4 && System.nanoTime() < deadline) {
                if (resumed.getJobStatus().get().isGloballyTerminalState()) {
                    resumed.getJobExecutionResult().get();
                    fail("Native Hudi source ended early");
                }
                Thread.sleep(100);
            }
            assertEquals(List.of("order-a", "order-b", "order-c", "order-d"),
                    Files.readAllLines(Path.of(output)).stream().sorted().toList());
        } finally {
            resumed.cancel().get(10, TimeUnit.SECONDS);
        }
    }
}
