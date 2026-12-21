package io.transductive.lakecursor;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.UUID;

/** Ordered delivery from the driver's reporting thread. */
final class HudiSparkReports {
    static final ObjectMapper JSON = new ObjectMapper();
    private final LakecursorHudiSpark.Config config;
    private final long started;
    private final ReportTransport transport;

    HudiSparkReports(LakecursorHudiSpark.Config config, long started, ReportTransport transport) {
        this.transport = transport;
        this.config = config;
        this.started = started;
    }

    private final LinkedHashSet<String> seen = new LinkedHashSet<>();
    private String processed;
    private String head;

    boolean advance(HudiTimeline timeline, String end, long time, Map<String, Object> metrics) throws IOException {
        // A mismatched table or an archived offset provides no current proof of the reader position.
        if (!timeline.completions().contains(end)) return false;
        String through = timeline.through(end);
        if (through == null) return false;

        long observedAt = System.currentTimeMillis();
        var window = timeline.revisions().descendingSet().stream().limit(100).sorted().toList();
        if (!seen.contains(through) && !window.contains(through)) observe(timeline, through, false, observedAt);
        for (var revision : window) {
            boolean newest = revision.equals(timeline.head());
            if (seen.contains(revision) && (!newest || revision.equals(head))) continue;
            observe(timeline, revision, newest, observedAt);
        }
        if (through.equals(processed)) return true;
        metrics.put("revision", through);
        send("consumer.processed", time, Map.of("revision", through, "spark_batch", metrics));
        if (config.reportCheckpoints()) send("consumer.checkpoint", time, Map.of("revision", through));
        processed = through;
        return true;
    }

    private void observe(HudiTimeline timeline, String revision, boolean newest, long time) throws IOException {
        var fields = new LinkedHashMap<String, Object>();
        fields.put("revision", revision);
        fields.put("revision_type", "instant");
        String parent = timeline.revisions().lower(revision);
        if (parent != null) fields.put("parent", parent);
        fields.put("observed_head", newest);
        send("revision.observed", time, fields);
        if (newest) head = revision;
        seen.add(revision);
        if (seen.size() > 100) seen.remove(seen.iterator().next());
    }

    private void send(String type, long time, Map<String, Object> fields) throws IOException {
        var msg = new LinkedHashMap<String, Object>();
        msg.put("event_id", UUID.randomUUID().toString());
        msg.put("type", type);
        msg.put("timestamp_ms", time);
        msg.put("run_started_ms", started);
        msg.put("dataset", config.dataset());
        msg.put("consumer", config.queryName());
        msg.put("reference", "main");
        msg.put("format", "Hudi");
        msg.put("engine", "Spark");
        msg.putAll(fields);
        transport.send(msg);
    }
}
