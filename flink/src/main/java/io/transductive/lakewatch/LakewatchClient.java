package io.transductive.lakewatch;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** One ordered, best-effort metadata channel per reader. Never sends a row or table path. */
public final class LakewatchClient implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(LakewatchClient.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    public record Config(String endpoint, String dataset, String consumer, String reference)
            implements Serializable {
        public Config {
            ReportHttp.base(endpoint);
            if (dataset.isBlank() || consumer.isBlank() || reference.isBlank()) {
                throw new IllegalArgumentException("Expected an HTTP(S) endpoint and nonempty reader identifiers");
            }
        }
    }

    public record Snapshot(String id, String parent, long committedAtMs, String operation,
                           Long bytes, Long records, Long files) implements Serializable {}

    private final Config config;
    private ReportHttp http;
    private final String instance;
    private final long runStartedMs = System.currentTimeMillis();
    private final ThreadPoolExecutor sender = new ThreadPoolExecutor(
            1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(128), task -> {
                Thread thread = new Thread(task, "lakewatch-reports");
                thread.setDaemon(true);
                return thread;
            });

    public LakewatchClient(Config config, String instance) {
        this.config = config;
        this.instance = instance;
    }

    public void observed(Snapshot snapshot, boolean head) {
        var event = event("revision.observed");
        event.put("revision", snapshot.id());
        if (snapshot.parent() != null) event.put("parent", snapshot.parent());
        else event.put("root", true);
        event.put("observed_head", head);
        event.put("committed_at_ms", snapshot.committedAtMs());
        event.put("operation", snapshot.operation());
        event.put("bytes", snapshot.bytes());
        event.put("records", snapshot.records());
        event.put("files", snapshot.files());
        enqueue(event);
    }

    public void progress(String current, String next) {
        progress(current, next, null);
    }

    void progress(String current, String next, SplitTracker.Progress splits) {
        var event = event("consumer.progress");
        event.put("current", current);
        if (next != null) event.put("next", next);
        if (splits != null) event.put("split_progress", splits);
        enqueue(event);
    }

    public void processed(String revision, Long bytes, Long records, Long durationMs) {
        processed(revision, bytes, records, durationMs, null);
    }

    void processed(String revision, Long bytes, Long records, Long durationMs, SplitTracker.Progress splits) {
        var event = event("consumer.processed");
        event.put("revision", revision);
        event.put("processed_bytes", bytes);
        event.put("processed_records", records);
        event.put("duration_ms", durationMs);
        if (splits != null) event.put("split_progress", splits);
        enqueue(event);
    }

    public void checkpoint(String revision) {
        var event = event("consumer.checkpoint");
        event.put("revision", revision);
        enqueue(event);
    }

    private Map<String, Object> event(String type) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("type", type);
        event.put("event_id", UUID.randomUUID().toString());
        event.put("timestamp_ms", System.currentTimeMillis());
        event.put("run_started_ms", runStartedMs);
        event.put("dataset", config.dataset());
        event.put("reference", config.reference());
        event.put("consumer", config.consumer());
        event.put("instance", instance);
        event.put("engine", "Flink");
        event.put("format", "Iceberg");
        return event;
    }

    private void enqueue(Map<String, Object> event) {
        try {
            sender.execute(() -> {
                try {
                    byte[] body = JSON.writeValueAsBytes(event);
                    // One transport retry with the same ID, in order.
                    if (http == null) http = new ReportHttp(config.endpoint());
                    int status;
                    try {
                        status = http.post(body);
                    } catch (IOException e) {
                        status = http.post(body);
                    }
                    if (status / 100 != 2) LOG.warn("Lakewatch rejected {} (HTTP {})", event.get("type"), status);
                } catch (IOException | RuntimeException e) {
                    LOG.warn("Lakewatch report dropped: {}", e.getClass().getSimpleName());
                }
            });
        } catch (RejectedExecutionException e) {
            LOG.warn("Lakewatch queue full or closed, dropping {}", event.get("type"));
        }
    }

    @Override
    public void close() {
        sender.shutdown();
        try {
            if (!sender.awaitTermination(3, TimeUnit.SECONDS)) sender.shutdownNow();
        } catch (InterruptedException e) {
            sender.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
