package io.transductive.lakewatch;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** One ordered queue per coordinator. No table reads or HTTP calls on the Flink coordinator thread. */
final class HudiFlinkReporter implements AutoCloseable {
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(HudiFlinkReporter.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private final LakewatchHudiFlink.Config config;
    private final HoodieTableMetaClient table;
    private final long started = System.currentTimeMillis();
    private final ThreadPoolExecutor sender = new ThreadPoolExecutor(
            1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(128), task -> {
                var thread = new Thread(task, "lakewatch-hudi-flink");
                thread.setDaemon(true);
                return thread;
            });
    private HoodieTableMetaClient reader;
    private ReportHttp http;
    private String previousHead;
    private final LinkedHashSet<String> confirmed = new LinkedHashSet<>();

    HudiFlinkReporter(LakewatchHudiFlink.Config config, HoodieTableMetaClient table) {
        this.config = config;
        this.table = table;
    }

    void discovered(String requested, String offset) {
        enqueue(() -> {
            if (reader == null) reader = HoodieTableMetaClient.reload(table);
            var timeline = HudiTimeline.read(reader);
            // For all-archived ranges Hudi can substitute an active file-slice
            // threshold for the actual offset. Require evidence for both instants.
            if (timeline.revisions().contains(offset) && reader.getActiveTimeline().getCommitsTimeline()
                    .filterCompletedInstants().getInstantsAsStream()
                    .anyMatch(i -> requested.equals(i.requestedTime()) && i.getCompletionTime().compareTo(offset) <= 0)) {
                confirmed.add(offset);
                if (confirmed.size() > 1024) confirmed.remove(confirmed.iterator().next());
            }
            String head = timeline.head();
            if (head == null || head.equals(previousHead)) return;
            // Limit history and link each write only to an actual preceding write.
            var nodes = new ArrayDeque<String>();
            for (String id : timeline.revisions().descendingSet()) {
                if (nodes.size() == 100 || id.equals(previousHead)) break;
                nodes.addFirst(id);
            }
            long observedAt = System.currentTimeMillis();
            for (String id : nodes) {
                var node = event("revision.observed");
                node.put("timestamp_ms", observedAt);
                node.put("revision", id);
                node.put("revision_type", "instant");
                node.put("observed_head", id.equals(head));
                String parent = timeline.revisions().lower(id);
                if (parent != null) node.put("parent", parent);
                send(node);
            }
            previousHead = head;
        });
    }

    void progress(SplitTracker.Progress splits) {
        var report = event("consumer.progress");
        report.put("current", splits.revision());
        report.put("split_progress", splits);
        enqueue(() -> sendConfirmed(report, splits));
    }

    void processed(SplitTracker.Progress splits) {
        var report = event("consumer.processed");
        report.put("revision", splits.revision());
        report.put("split_progress", splits);
        enqueue(() -> sendConfirmed(report, splits));
    }

    void checkpoint(String offset) {
        var report = event("consumer.checkpoint");
        report.put("revision", offset);
        enqueue(() -> {
            if (confirmed.contains(offset)) send(report);
        });
    }

    private void sendConfirmed(Map<String, Object> report, SplitTracker.Progress splits) throws IOException {
        if (!confirmed.contains(splits.revision())) return;
        if (splits.workers().stream().anyMatch(worker ->
                (!worker.current().isEmpty() && !confirmed.contains(worker.current())) ||
                (!worker.last_finished().isEmpty() && !confirmed.contains(worker.last_finished())))) {
            report.remove("split_progress");
        }
        send(report);
    }

    private Map<String, Object> event(String type) {
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("type", type);
        report.put("event_id", UUID.randomUUID().toString());
        report.put("timestamp_ms", System.currentTimeMillis());
        report.put("run_started_ms", started);
        report.put("dataset", config.dataset());
        report.put("reference", "main");
        report.put("consumer", config.consumer());
        report.put("format", "Hudi");
        report.put("engine", "Flink");
        return report;
    }

    private void send(Map<String, Object> report) throws IOException {
        byte[] body = JSON.writeValueAsBytes(report);
        // Preserve the pointer if a large worker list exceeds the HTTP event size.
        if (body.length > 16384 && report.remove("split_progress") != null) {
            body = JSON.writeValueAsBytes(report);
        }
        if (http == null) http = new ReportHttp(config.endpoint());
        int status;
        try {
            status = http.post(body);
        } catch (IOException e) {
            status = http.post(body);
        }
        if (status / 100 != 2) throw new IOException("Lakewatch returned HTTP " + status);
    }

    @FunctionalInterface
    private interface Delivery { void run() throws IOException; }

    private void enqueue(Delivery delivery) {
        try {
            sender.execute(() -> {
                try {
                    delivery.run();
                } catch (IOException | RuntimeException | LinkageError error) {
                    LOG.warn("Dropped Lakewatch report ({})", error.getClass().getSimpleName());
                }
            });
        } catch (RejectedExecutionException error) {
            LOG.warn("Lakewatch delivery queue full or closed");
        }
    }

    @Override public void close() {
        sender.shutdown();
        try {
            if (!sender.awaitTermination(3, TimeUnit.SECONDS)) sender.shutdownNow();
        } catch (InterruptedException error) {
            sender.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
