package io.transductive.lakecursor;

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

/**
 * Ordered, best-effort reporter for a single reader execution.
 * The source wrapper manages this client for you. Custom readers should create one client
 * per execution and close it on shutdown. Calls enqueue metadata on a bounded background
 * queue. An outage or a full queue can drop observations.
 *
 * <p>Use the same opaque snapshot ID throughout. A discovered head, a partially read
 * snapshot, a completed snapshot and a durable checkpoint are separate observations.
 */
public final class LakecursorClient implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(LakecursorClient.class);
    private static final ObjectMapper JSON = new ObjectMapper();

    /**
     * Stable identity for a source, also used when restoring a job.
     * Set Basic credentials and the optional forward proxy in the JobManager environment.
     * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
     * @param dataset catalog-qualified label shared by readers of the same table
     * @param consumer unique logical reader name within this dataset and branch
     * @param reference branch followed by the source, usually {@code main}
     * @serial exclude
     */
    public record Config(String endpoint, String dataset, String consumer, String reference)
            implements Serializable {
        /**
         * Creates a validated configuration.
         * @param endpoint HTTP(S) base URL, host (HTTP port 7878), or grpc(s):// with the optional gRPC JAR
         * @param dataset table label
         * @param consumer logical reader name
         * @param reference Iceberg branch
         * @throws IllegalArgumentException for invalid endpoints or blank identifiers
         */
        public Config {
            ReportTransport.endpoint(endpoint);
            if (dataset.isBlank() || consumer.isBlank() || reference.isBlank()) {
                throw new IllegalArgumentException("Expected an endpoint and nonempty reader identifiers");
            }
        }
    }

    /**
     * One snapshot from Iceberg metadata. Use null for unavailable counts.
     * @param id opaque snapshot ID in decimal string form
     * @param parent preceding snapshot ID, null only for a confirmed root
     * @param committedAtMs commit time in Unix milliseconds
     * @param operation append, replace, overwrite or delete
     * @param bytes added file bytes
     * @param records added record count
     * @param files added data file count
     * @serial exclude
     */
    public record Snapshot(String id, String parent, long committedAtMs, String operation,
                           Long bytes, Long records, Long files) implements Serializable {}

    private final Config config;
    private final ReportTransport transport;
    private final String instance;
    private final long runStartedMs = System.currentTimeMillis();
    private final ThreadPoolExecutor sender = new ThreadPoolExecutor(
            1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(128), task -> {
                Thread thread = new Thread(task, "lakecursor-reports");
                thread.setDaemon(true);
                return thread;
            });

    /**
     * Starts a new reporting execution with a fresh start time.
     * @param config stable source identity and endpoint
     * @param instance stable independent reader instance or an empty string for a group
     */
    public LakecursorClient(Config config, String instance) {
        this.config = config;
        this.transport = new ReportTransport(config.endpoint(), JSON::writeValueAsBytes);
        this.instance = instance;
    }

    /**
     * Reports a node and its incoming parent link, independently of processing.
     * @param snapshot metadata from the table
     * @param head true only for the observed branch head, false for historical nodes
     */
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
        if (head) {
            latestHead = new HeadDelivery(event);
            enqueue(event, latestHead);
        } else {
            enqueue(event);
        }
    }

    // Only the coordinator schedules a retry. The sender marks the exact attempt
    // that failed, so a delayed failure cannot revive a superseded head.
    private static final class HeadDelivery {
        final Map<String, Object> event;
        volatile boolean failed;
        HeadDelivery(Map<String, Object> event) { this.event = event; }
    }
    private HeadDelivery latestHead;

    void retryHead() {
        var pending = latestHead;
        if (pending != null && pending.failed) {
            pending.failed = false;
            enqueue(pending.event, pending);
        }
    }

    /**
     * Reports work in flight without advancing the completed position.
     * @param current snapshot being read
     * @param next next known snapshot or null
     */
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

    /**
     * Reports the last fully completed snapshot. Supply only measured interval deltas.
     * @param revision completed snapshot ID
     * @param bytes bytes processed in this interval or null
     * @param records records processed in this interval or null
     * @param durationMs elapsed processing milliseconds or null
     */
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

    /**
     * Reports a confirmed recovery position. Skip this call when checkpointing is off.
     * @param revision completed snapshot captured at the acknowledged barrier
     */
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
        enqueue(event, null);
    }

    private void enqueue(Map<String, Object> event, HeadDelivery head) {
        try {
            sender.execute(() -> {
                try {
                    transport.send(event);
                } catch (IOException | RuntimeException | LinkageError e) {
                    if (head != null) head.failed = true;
                    LOG.warn("Lakecursor report delivery failed: {}", e.getClass().getSimpleName());
                }
            });
        } catch (RejectedExecutionException e) {
            if (head != null) head.failed = true;
            LOG.warn("Lakecursor queue full or closed for {}", event.get("type"));
        }
    }

    /** Stops accepting reports and waits up to three seconds for pending delivery. */
    @Override
    public void close() {
        sender.shutdown();
        try {
            if (!sender.awaitTermination(3, TimeUnit.SECONDS)) sender.shutdownNow();
        } catch (InterruptedException e) {
            sender.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            transport.close();
        }
    }
}
