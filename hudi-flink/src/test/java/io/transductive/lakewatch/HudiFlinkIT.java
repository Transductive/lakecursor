package io.transductive.lakewatch;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.configuration.FlinkOptions;
import org.apache.hudi.source.HoodieScanContext;
import org.apache.hudi.source.HoodieSource;
import org.apache.hudi.source.enumerator.HoodieContinuousSplitEnumerator;
import org.apache.hudi.source.reader.BatchRecords;
import org.apache.hudi.source.reader.HoodieRecordEmitter;
import org.apache.hudi.source.reader.RecordLimiter;
import org.apache.hudi.source.reader.function.SplitReaderFunction;
import org.apache.hudi.source.split.*;
import org.apache.hudi.source.split.assign.HoodieSplitNumberAssigner;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/** Real continuous enumerator and source readers, deterministic discovery and row fixtures. */
class HudiFlinkIT {
    private static final String FIRST = "20260101000002000";
    private static final String LAST = "20260101000004000";

    static class FixtureSource extends HoodieSource<String> {
        private final HoodieScanContext scan;

        FixtureSource(HoodieScanContext scan, HoodieTableMetaClient table) {
            super(scan, Rows::new, new HoodieSourceSplitComparator(), table, new HoodieRecordEmitter<>());
            this.scan = scan;
        }

        @Override public HoodieContinuousSplitEnumerator createEnumerator(SplitEnumeratorContext<HoodieSourceSplit> ctx) {
            return new HoodieContinuousSplitEnumerator("orders", ctx,
                    new DefaultHoodieSplitProvider(new HoodieSplitNumberAssigner(ctx.currentParallelism())),
                    previous -> {
                        if (LAST.equals(previous) || (previous != null && !Files.exists(
                                Path.of(scan.getPath().toString(), "continue")))) return HoodieContinuousSplitBatch.EMPTY;
                        String requested = previous == null ? "20260101000001000" : "20260101000003000";
                        int number = previous == null ? 0 : 2;
                        return new HoodieContinuousSplitBatch(
                                List.of(split(number, requested), split(number + 1, requested)),
                                requested, previous == null ? FIRST : LAST);
                    }, scan, Option.empty());
        }

        private HoodieSourceSplit split(int id, String requested) {
            return new HoodieSourceSplit(id, "/unused", Option.empty(), scan.getPath().toString(), "",
                    "payload_combine", requested, "file" + id, Option.empty());
        }
    }

    static class Rows implements SplitReaderFunction<String> {
        boolean emitted;
        public void open(HoodieSourceSplit split) { emitted = false; }
        public BatchRecords<String> readBatch(HoodieSourceSplit split, int limit, BooleanSupplier interrupted) {
            if (emitted) return null;
            emitted = true;
            return BatchRecords.forRecords(split.splitId(), List.of(split.getFileId()), 0, 1L);
        }
        public void closeCurrentSplit() {}
        public void close() {}
    }

    @Test @Timeout(90)
    void twoReadersCompleteBothBatchesAndCheckpoint(@TempDir Path path) throws Exception {
        var table = HoodieTableMetaClient.newTableBuilder().setTableType("COPY_ON_WRITE").setTableName("orders")
                .initTable(new HadoopStorageConfiguration(true), path.toString());
        var timeline = path.resolve(".hoodie/timeline");
        Files.createFile(timeline.resolve("20260101000001000_" + FIRST + ".commit"));
        Files.createFile(timeline.resolve("20260101000003000_" + LAST + ".commit"));
        assertEquals(LAST, HudiTimeline.read(table).head());
        var conf = new Configuration().set(FlinkOptions.READ_STREAMING_CHECK_INTERVAL, 1);
        var scan = HoodieScanContext.builder().isStreaming(true).path(table.getBasePath()).conf(conf)
                .maxPendingSplits(10).limit(RecordLimiter.NO_LIMIT).build();
        var nativeSource = new FixtureSource(scan, table);
        String dataset = "smoke.hudi_flink_" + UUID.randomUUID().toString().substring(0, 8);
        System.out.println("Hudi Flink dataset " + dataset);
        String endpoint = System.getProperty("lakewatch.url",
                System.getenv().getOrDefault("LAKEWATCH_URL", "http://127.0.0.1:7878"));
        var http = new ReportHttp(endpoint);
        var config = new LakewatchHudiFlink.Config(System.getenv().getOrDefault("LAKEWATCH_REPORT_ENDPOINT", endpoint), dataset, "orders-flink");
        var source = LakewatchHudiFlink.wrap(nativeSource, table, config);
        assertEquals(nativeSource.getEnumeratorCheckpointSerializer().getClass(),
                source.getEnumeratorCheckpointSerializer().getClass());
        assertEquals(nativeSource.getSplitSerializer().getClass(), source.getSplitSerializer().getClass());
        var env = StreamExecutionEnvironment.createLocalEnvironment(2,
                new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none"));
        env.enableCheckpointing(500L);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "orders", Types.STRING)
                .uid("orders").setParallelism(2).print();
        var job = env.executeAsync("Hudi V2 smoke");
        try {
            assertPosition(http, job, dataset, FIRST, 1);
            Files.createFile(path.resolve("continue"));
            assertPosition(http, job, dataset, LAST, 0);
        } finally {
            job.cancel().get(10, TimeUnit.SECONDS);
        }
    }

    private void assertPosition(ReportHttp http, JobClient job, String dataset,
                                String instant, int lag) throws Exception {
        var json = new ObjectMapper();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(35);
        while (System.nanoTime() < deadline) {
            if (job.getJobStatus().get().isGloballyTerminalState()) {
                job.getJobExecutionResult().get();
                fail("Job ended before reaching " + instant);
            }
            for (JsonNode row : json.readTree(http.overview()).required("consumers")) {
                if (!dataset.equals(row.path("dataset").asText()) || !instant.equals(row.path("checkpoint").asText())) {
                    continue;
                }
                assertEquals("Flink", row.required("engine").asText());
                assertEquals("Hudi", row.required("format").asText());
                assertEquals(instant, row.required("processed").asText());
                assertEquals(LAST, row.required("head").asText());
                assertEquals(lag, row.at("/lag/revisions").asInt(-1));
                assertEquals(lag, row.at("/checkpoint_lag/revisions").asInt(-1));
                assertEquals(2, row.at("/split_progress/finished").asInt());
                assertEquals(2, row.at("/split_progress/workers").size());
                System.out.println("Processed and checkpointed " + instant + ", lag " + lag);
                return;
            }
            Thread.sleep(100);
        }
        fail("Missing checkpoint " + instant + " for " + dataset);
    }
}
