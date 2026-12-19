package io.transductive.lakewatch;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.UUID;

/** Ordered HTTP delivery from the driver's reporting thread. */
final class HudiSparkReports {
    static final ObjectMapper JSON = new ObjectMapper();
    private final LakewatchHudiSpark.Config config;
    private final long started;
    private ReportHttp http;

    HudiSparkReports(LakewatchHudiSpark.Config config, long started) {
        this.config = config;
        this.started = started;
    }

    private final LinkedHashSet<String> seen = new LinkedHashSet<>();
    private String processed;
    private String head;

    static String offset(String raw) throws IOException {
        if (raw == null) return null;
        var json = JSON.readTree(raw);
        String value = json.path("offsetCommitTime").textValue();
        return value != null && value.matches("[0-9]{17}") && !"00000000000000000".equals(value)
                ? value : null;
    }

    void advance(HudiTimeline timeline, String end, long time, Map<String, Object> metrics) throws IOException {
        // A mismatched table or an archived offset provides no current proof of the reader position.
        if (!timeline.completions().contains(end)) return;
        String through = timeline.through(end);
        if (through == null) return;

        long observedAt = System.currentTimeMillis();
        var window = timeline.revisions().descendingSet().stream().limit(100).sorted().toList();
        if (!seen.contains(through) && !window.contains(through)) observe(timeline, through, false, observedAt);
        for (var revision : window) {
            boolean newest = revision.equals(timeline.head());
            if (seen.contains(revision) && (!newest || revision.equals(head))) continue;
            observe(timeline, revision, newest, observedAt);
        }
        if (through.equals(processed)) return;
        metrics.put("revision", through);
        send("consumer.processed", time, Map.of("revision", through, "spark_batch", metrics));
        if (config.reportCheckpoints()) send("consumer.checkpoint", time, Map.of("revision", through));
        processed = through;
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
        byte[] body = JSON.writeValueAsBytes(msg);
        if (http == null) http = new ReportHttp(config.endpoint());
        int status;
        try {
            status = http.post(body);
        } catch (IOException e) {
            status = http.post(body);
        }
        if (status / 100 != 2) throw new IOException("Rejected Lakewatch report");
    }
}
