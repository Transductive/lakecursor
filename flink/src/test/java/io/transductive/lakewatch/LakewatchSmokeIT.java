package io.transductive.lakewatch;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class LakewatchSmokeIT {
    private final String endpoint = System.getProperty("lakewatch.url", "http://127.0.0.1:7878");
    private final String dataset = "smoke.iceberg_" + UUID.randomUUID().toString().substring(0, 8);
    private final ObjectMapper json = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    static Stream<Boolean> modes() {
        return switch (System.getProperty("lakewatch.mode", "both")) {
            case "both" -> Stream.of(false, true);
            case "off" -> Stream.of(false);
            case "on", "rescale", "catchup" -> Stream.of(true);
            default -> throw new IllegalArgumentException("lakewatch.mode must be both, on, off, rescale or catchup");
        };
    }

    private JsonNode reader() throws Exception {
        var request = HttpRequest.newBuilder(URI.create(endpoint).resolve("/api/v1/overview"))
                .timeout(Duration.ofSeconds(4)).build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode(), "Lakewatch overview");
        for (JsonNode row : json.readTree(response.body()).required("consumers")) {
            if (dataset.equals(row.path("dataset").asText())) return row;
        }
        return null;
    }

    private static boolean running(JobClient job) throws Exception {
        JobStatus status = job.getJobStatus().get(5, TimeUnit.SECONDS);
        if (status.isTerminalState()) {
            job.getJobExecutionResult().get(10, TimeUnit.SECONDS);
            fail("Stream stopped early: " + status);
        }
        return status == JobStatus.RUNNING;
    }

    private JobClient deploy(MockIcebergSource source, String name, boolean checkpoints,
                             int parallelism, String savepoint) throws Exception {
        var config = new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        if (savepoint != null) {
            SavepointRestoreSettings.toConfiguration(SavepointRestoreSettings.forPath(savepoint), config);
        }
        var env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, config);
        env.setParallelism(parallelism);
        if (checkpoints) env.enableCheckpointing(2000);
        var reader = new LakewatchClient.Config(endpoint, dataset, name, "main");
        var iceberg = "catchup".equals(System.getProperty("lakewatch.mode"))
                ? source.catchUpSource() : source.source();
        MockIcebergSource.deploy(env, LakewatchIceberg.wrap(iceberg, reader));
        var graph = env.getStreamGraph();
        graph.setJobName("Lakewatch " + name);
        if (savepoint != null) graph.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(savepoint));
        return env.executeAsync(graph);
    }

    @ParameterizedTest(name = "MockIcebergSource to print, checkpoints={0}")
    @MethodSource("modes")
    void streamsToLakewatch(boolean checkpoints, @TempDir Path dir) throws Exception {
        int seconds = Integer.parseInt(System.getProperty("lakewatch.seconds", "30"));
        assertTrue(seconds >= 30 && seconds <= 1200, "lakewatch.seconds must be 30..1200");
        assertNull(reader());
        String name = checkpoints ? "flink-checkpointed" : "flink-incremental";
        var source = new MockIcebergSource(dir);
        String first = source.append();
        boolean rescale = "rescale".equals(System.getProperty("lakewatch.mode"));
        boolean catchUp = "catchup".equals(System.getProperty("lakewatch.mode"));
        int backlog = catchUp ? Integer.parseInt(System.getProperty("lakewatch.backlog", "100")) : 1;
        assertTrue(backlog > 0, "lakewatch.backlog must be a positive snapshot count");
        if (catchUp) name = "flink-catchup";
        if (rescale) name = "flink-rescaled";
        System.out.printf("Watch %s for %ds at %s/?page=consumers%n", dataset, seconds, endpoint);
        // One real baseline completion leaves exactly the requested number of snapshots.
        var revisions = new ArrayList<String>();
        revisions.add(first);
        if (!rescale) {
            for (int n = 0; n < backlog; n++) revisions.add(source.append());
        }
        String head = revisions.get(revisions.size() - 1);
        if (catchUp) System.out.printf("Seeded baseline plus %d snapshots through %s%n", backlog, head);
        String restoredFrom = null;
        if (rescale) {
            var original = deploy(source, name, true, 3, null);
            String savepoint;
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(35).toNanos();
                while (true) {
                    running(original);
                    assertTrue(System.nanoTime() < deadline, "No in-flight work before savepoint");
                    var row = reader();
                    if (row != null && first.equals(head) && first.equals(row.path("processed").asText())) {
                        head = source.append();
                        revisions.add(head);
                    }
                    if (row != null && first.equals(row.path("processed").asText())
                            && head.equals(row.path("current").asText())
                            && row.at("/split_progress/workers").size() == 3) break;
                    Thread.sleep(60);
                }
                savepoint = original.stopWithSavepoint(false, dir.resolve("savepoints").toUri().toString(),
                        SavepointFormatType.CANONICAL).get(30, TimeUnit.SECONDS);
            } catch (Throwable failure) {
                original.cancel();
                throw failure;
            }
            System.out.println("Restoring open splits from three workers onto two");
            restoredFrom = savepoint;
        }
        int parallelism = rescale ? 2 : 3;
        JobClient job = deploy(source, name, checkpoints, parallelism, restoredFrom);
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            while (!running(job)) {
                assertTrue(System.nanoTime() < deadline, "MiniCluster did not start");
                Thread.sleep(200);
            }
            if (rescale) {
                // No new snapshots yet. The first poll should discard the previous
                // coordinator's position without claiming the restored splits are done.
                while (reader() != null) {
                    assertTrue(running(job));
                    assertTrue(System.nanoTime() < deadline, "Previous run still visible after restore");
                    Thread.sleep(100);
                }
            }
            long start = System.nanoTime();
            int nextAppend = 3;
            var positions = new HashSet<String>();
            boolean parallel = false;
            long peakLag = 0;
            boolean narrowed = false;
            while (true) {
                assertTrue(running(job));
                long elapsed = Duration.ofNanos(System.nanoTime() - start).toSeconds();
                if (elapsed >= seconds) break;
                if (elapsed >= nextAppend && elapsed < seconds - 6) {
                    head = source.append();
                    revisions.add(head);
                    nextAppend += 3;
                }
                var row = reader();
                if (row != null) {
                    var open = new HashSet<String>();
                    for (var worker : row.at("/split_progress/workers")) {
                        if (worker.path("split").asInt() > 0) {
                            assertTrue(open.add(worker.get("current").asText() + "/" + worker.get("split")));
                        }
                    }
                    parallel |= open.size() >= 2;
                    String position = row.required("processed").asText();
                    if (catchUp && row.at("/lag/revisions").isIntegralNumber()) {
                        int distance = revisions.indexOf(row.required("head").asText()) - revisions.indexOf(position);
                        assertEquals(distance, row.at("/lag/revisions").asInt());
                        narrowed |= distance < peakLag;
                        peakLag = Math.max(peakLag, distance);
                    }
                    if (!position.isEmpty() && positions.add(position)) {
                        System.out.printf("%s processed=%s lag=%s snapshots checkpoint=%s%n",
                                dataset, position, row.at("/lag/revisions"), row.required("checkpoint"));
                    }
                    if (!checkpoints) {
                        assertTrue(row.required("checkpoint_lag").isNull());
                        assertEquals("", row.required("checkpoint").asText());
                    }
                }
                Thread.sleep(300);
            }
            assertTrue(parallel, "Expected distinct simultaneous split assignments");
            assertTrue(positions.size() >= 2, "Expected the live reader pointer to move");
            var last = reader();
            assertNotNull(last, "No Flink reader reported");
            assertNotEquals(first, head);
            assertEquals(name, last.required("name").asText());
            assertEquals("processed", last.required("lag_source").asText());
            assertEquals(head, last.required("head").asText());
            int snapshots = revisions.size();
            int remaining = last.at("/lag/revisions").asInt(-1);
            if (catchUp) {
                assertTrue(narrowed, "Expected processing lag to shrink while the head advances");
                assertTrue(remaining >= 0 && remaining < peakLag, "Expected a smaller measured backlog");
                assertEquals(revisions.get(snapshots - 1 - remaining), last.required("processed").asText());
                int durable = revisions.indexOf(last.required("checkpoint").asText());
                assertTrue(durable >= 0, "Missing checkpoint");
                assertEquals(snapshots - 1 - durable, last.at("/checkpoint_lag/revisions").asInt(-1));
                System.out.printf("%s peak lag %d, remaining %d snapshots%n", dataset, peakLag, remaining);
            }
            var workers = last.at("/split_progress/workers");
            assertEquals(parallelism, workers.size());
            long completed = 0;
            for (var worker : workers) {
                assertTrue(worker.required("completed").asLong() > 0);
                completed += worker.required("completed").asLong();
            }
            if (catchUp && remaining > 0) {
                // A short observation window can end while workers are still catching up.
                assertTrue(completed >= (long) (snapshots - remaining) * MockIcebergSource.FILES);
                assertTrue(completed < (long) snapshots * MockIcebergSource.FILES);
                return;
            }
            assertEquals(head, last.required("processed").asText());
            if (rescale) {
                // Only fresh plans are counted after a restore. Iceberg owns all previous work.
                assertEquals((long) (snapshots - 2) * MockIcebergSource.FILES, completed);
            } else {
                assertEquals((long) snapshots * MockIcebergSource.FILES, completed);
            }
            assertEquals(MockIcebergSource.FILES, last.at("/split_progress/finished").asInt());
            assertEquals(0, last.required("lag").required("revisions").asInt(-1));
            assertEquals(checkpoints ? head : "", last.required("checkpoint").asText());
            assertEquals(!checkpoints, last.required("checkpoint_lag").isNull());
            if (checkpoints) assertEquals(0, last.at("/checkpoint_lag/revisions").asInt(-1));
            System.out.printf("%s processed %d snapshots through %s, checkpoints=%s%n",
                    dataset, snapshots, head, checkpoints);
        } finally {
            try {
                if (!job.getJobStatus().get(5, TimeUnit.SECONDS).isTerminalState()) {
                    job.cancel().get(15, TimeUnit.SECONDS);
                }
            } catch (IllegalStateException stopped) {
                // The local executor shuts down automatically if the source fails.
                if (!stopped.getMessage().contains("already been shut down")) throw stopped;
            }
        }
    }
}
