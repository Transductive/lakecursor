package io.transductive.lakecursor;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** Ordered delivery from the driver's reporting thread. */
final class SparkReports {
    static final ObjectMapper JSON = new ObjectMapper();
    private final LakecursorSpark.Config config;
    private final long started;
    private final ReportTransport transport;

    SparkReports(LakecursorSpark.Config config, long started, ReportTransport transport) {
        this.transport = transport;
        this.config = config;
        this.started = started;
    }

    void send(String type, long time, Map<String, Object> fields) throws IOException {
        var msg = new LinkedHashMap<String, Object>();
        msg.put("event_id", UUID.randomUUID().toString());
        msg.put("type", type);
        msg.put("timestamp_ms", time);
        msg.put("run_started_ms", started);
        msg.put("dataset", config.dataset());
        msg.put("consumer", config.queryName());
        msg.put("reference", "main");
        msg.put("format", "Iceberg");
        msg.put("engine", "Spark");
        msg.putAll(fields);
        transport.send(msg);
    }
}
