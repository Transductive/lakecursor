package io.transductive.lakewatch;

import org.apache.flink.api.common.JobStatus;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.JobClient;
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
            case "on" -> Stream.of(true);
            default -> throw new IllegalArgumentException("lakewatch.mode must be both, on or off");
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

    @ParameterizedTest(name = "MockIcebergSource to print, checkpoints={0}")
    @MethodSource("modes")
    void streamsToLakewatch(boolean checkpoints, @TempDir Path dir) throws Exception {
        int seconds = Integer.parseInt(System.getProperty("lakewatch.seconds", "30"));
        assertTrue(seconds >= 30 && seconds <= 300, "lakewatch.seconds must be 30..300");
        assertNull(reader());
        String name = checkpoints ? "flink-checkpointed" : "flink-incremental";
        var source = new MockIcebergSource(dir);
        String first = source.append();
        String head = source.append();
        var config = new Configuration().set(RestartStrategyOptions.RESTART_STRATEGY, "none");
        var env = StreamExecutionEnvironment.createLocalEnvironment(1, config);
        env.setParallelism(1);
        if (checkpoints) env.enableCheckpointing(2000);
        source.deploy(env, new LakewatchClient.Config(endpoint, dataset, name, "main"));
        System.out.printf("Watch %s for %ds at %s/?page=consumers%n", dataset, seconds, endpoint);
        JobClient job = env.executeAsync("Lakewatch " + name);
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            while (!running(job)) {
                assertTrue(System.nanoTime() < deadline, "MiniCluster did not start");
                Thread.sleep(200);
            }
            long start = System.nanoTime();
            int nextAppend = 3;
            int snapshots = 2;
            var positions = new HashSet<String>();
            while (true) {
                assertTrue(running(job));
                long elapsed = Duration.ofNanos(System.nanoTime() - start).toSeconds();
                if (elapsed >= seconds) break;
                if (elapsed >= nextAppend && elapsed < seconds - 6) {
                    head = source.append();
                    snapshots++;
                    nextAppend += 3;
                }
                var row = reader();
                if (row != null) {
                    String position = row.required("processed").asText();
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
            assertTrue(positions.size() >= 2, "Expected the live reader pointer to move");
            var last = reader();
            assertNotNull(last, "No Flink reader reported");
            assertNotEquals(first, head);
            assertEquals(name, last.required("name").asText());
            assertEquals("processed", last.required("lag_source").asText());
            assertEquals(head, last.required("head").asText());
            assertEquals(head, last.required("processed").asText());
            assertEquals(2L * snapshots, last.required("processed_records").longValue());
            assertTrue(last.required("processed_bytes").longValue() > 0);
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
