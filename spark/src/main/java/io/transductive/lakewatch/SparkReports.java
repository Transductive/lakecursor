package io.transductive.lakewatch;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** Ordered HTTP delivery from the driver's reporting thread. */
final class SparkReports {
    static final ObjectMapper JSON = new ObjectMapper();
    private final LakewatchSpark.Config config;
    private final long started;
    private final URI endpoint;

    SparkReports(LakewatchSpark.Config config, long started) {
        this.config = config;
        this.started = started;
        this.endpoint = URI.create(config.endpoint()).resolve("/api/v1/events");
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
        byte[] body = JSON.writeValueAsBytes(msg);
        int status;
        try {
            status = post(body);
        } catch (IOException e) {
            status = post(body);
        }
        if (status / 100 != 2) throw new IOException("Rejected Lakewatch report");
    }

    private int post(byte[] body) throws IOException {
        if (Thread.currentThread().isInterrupted()) throw new InterruptedIOException();
        var connection = (HttpURLConnection) endpoint.toURL().openConnection();
        try {
            connection.setInstanceFollowRedirects(false);
            connection.setConnectTimeout(1000);
            connection.setReadTimeout(1500);
            connection.setRequestMethod("POST");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setDoOutput(true);
            connection.setFixedLengthStreamingMode(body.length);
            try (var out = connection.getOutputStream()) { out.write(body); }
            return connection.getResponseCode();
        } finally {
            connection.disconnect();
        }
    }
}
