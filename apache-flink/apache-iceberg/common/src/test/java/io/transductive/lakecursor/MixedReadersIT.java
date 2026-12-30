package io.transductive.lakecursor;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "lakecursor.mixed", matches = ".+")
class MixedReadersIT {
    static final String ENGINE = "flink";
    private final String url = System.getProperty("lakecursor.url");
    private final Path dir = Path.of(System.getProperty("lakecursor.mixed"));
    private final String dataset = "smoke." + dir.getFileName();
    private final ObjectMapper json = new ObjectMapper();
    private final Map<String, JobClient> jobs = new HashMap<>();
    private final ArrayList<String> snapshots = new ArrayList<>();
    private final Map<String, Integer> positions = new HashMap<>();
    private boolean spread;
    private boolean sawBacklog;

    private void deploy(MockIcebergSource table, String name, int workers, String restore) throws Exception {
        var config = new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        if (restore != null) SavepointRestoreSettings.toConfiguration(SavepointRestoreSettings.forPath(restore), config);
        var env = StreamExecutionEnvironment.createLocalEnvironment(workers, config);
        env.setParallelism(workers);
        if (!name.equals("flink-audit")) env.enableCheckpointing(1500);
        var reader = new LakecursorClient.Config(System.getenv().getOrDefault("LAKECURSOR_REPORT_ENDPOINT", url), dataset, name, "main");
        MockIcebergSource.deploy(env, LakecursorIceberg.wrap(table.catchUpSource(), reader));
        var graph = env.getStreamGraph();
        graph.setJobName(name);
        if (restore != null) graph.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(restore));
        jobs.put(name, env.executeAsync(graph));
    }

    private Map<String, JsonNode> read() throws Exception {
        for (var job : jobs.values()) {
            if (job.getJobStatus().get(5, TimeUnit.SECONDS).isTerminalState()) {
                job.getJobExecutionResult().get(5, TimeUnit.SECONDS);
                fail("A Flink reader stopped early");
            }
        }
        var result = new HashMap<String, JsonNode>();
        for (var row : json.readTree(new ReportHttp(url).overview()).required("consumers")) {
            if (dataset.equals(row.path("dataset").asText())) result.put(row.required("name").asText(), row);
        }
        var now = new HashMap<String, Integer>();
        for (var entry : result.entrySet()) {
            var row = entry.getValue();
            int i = snapshots.indexOf(row.required("processed").asText());
            int head = snapshots.indexOf(row.required("head").asText());
            if (i >= 0) {
                // One engine can report a newer head before the other supplies the
                // intervening links. Do not interpret an unknown distance as zero.
                var lag = row.at("/lag/revisions");
                if (!lag.isNull() || head == i) {
                    assertEquals(head - i, lag.asInt(-1));
                    sawBacklog |= head > i;
                }
                now.put(entry.getKey(), i + 1);
            }
        }
        if (!positions.equals(now)) {
            positions.clear();
            positions.putAll(now);
            System.out.println(dataset + " snapshot numbers " + now);
        }
        spread |= now.size() == 5 && new HashSet<>(now.values()).size() >= 3;
        return result;
    }

    private Map<String, JsonNode> await(java.util.function.Predicate<Map<String, JsonNode>> ready) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(Math.max(120, snapshots.size() * 9L));
        do {
            var rows = read();
            if (ready.test(rows)) return rows;
            Thread.sleep(200);
        } while (System.nanoTime() < deadline);
        return fail("Readers did not converge " + positions);
    }

    @Test void sharedTableAndRewind() throws Exception {
        run(Map.of());
    }

    void run(Map<String, String> catalog) throws Exception {
        var table = catalog.isEmpty() ? new MockIcebergSource(Files.createDirectories(dir.resolve("wh/db")))
                : new MockIcebergSource(catalog);
        snapshots.add(table.append());
        Files.createFile(dir.resolve("ready"));
        System.out.println("Watch " + dataset);
        try {
            deploy(table, "flink-fast", 3, null);
            deploy(table, "flink-audit", 1, null);
            deploy(table, "flink-restore", 2, null);
            await(rows -> positions.size() == 5);
            var original = jobs.get("flink-restore");
            String point = original.triggerSavepoint(dir.resolve("points").toUri().toString(),
                    SavepointFormatType.CANONICAL).get(30, TimeUnit.SECONDS);
            for (int i = 0; i < 5; i++) snapshots.add(table.append());
            await(rows -> positions.getOrDefault("flink-restore", 0) >= 5);
            int before = positions.get("flink-restore");
            original.cancel().get(20, TimeUnit.SECONDS);
            deploy(table, "flink-restore", 2, point);
            await(rows -> positions.containsKey("flink-restore") && positions.get("flink-restore") < before);
            System.out.println("Verified restore from snapshot 1, observed " + before + " -> " + positions.get("flink-restore"));
            int count = Integer.getInteger("lakecursor.snapshots", 10);
            assertTrue(count >= 7 && count <= 40);
            while (snapshots.size() < count) {
                snapshots.add(table.append());
                Thread.sleep(850);
                read();
            }
            String head = snapshots.get(count - 1);
            var last = await(rows -> positions.size() == 5 && positions.values().stream().allMatch(n -> n == count)
                    && rows.values().stream().allMatch(r -> r.path("name").asText().endsWith("audit")
                    || head.equals(r.path("checkpoint").asText())));
            assertTrue(spread, "Expected three distinct simultaneous positions");
            assertTrue(sawBacklog, "Expected a measurable backlog during catch-up");
            for (var entry : last.entrySet()) {
                boolean spark = entry.getKey().startsWith("spark");
                var row = entry.getValue();
                assertEquals(spark ? "Spark" : "Flink", row.required("engine").asText());
                assertEquals(spark, row.hasNonNull("spark_batch"));
                assertEquals(!spark, row.hasNonNull("split_progress"));
                assertEquals(entry.getKey().endsWith("audit"), row.path("checkpoint_lag").isNull());
                assertEquals(head, row.required("head").asText());
            }
            Files.createFile(dir.resolve("complete"));
            System.out.println("Five readers reached " + head + " on " + dataset);
        } finally {
            Files.createFile(dir.resolve("stop"));
            for (var job : jobs.values()) {
                try { job.cancel().get(15, TimeUnit.SECONDS); }
                catch (Exception stopped) { System.err.println(stopped.getMessage()); }
            }
        }
    }
}
