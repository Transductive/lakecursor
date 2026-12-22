package io.transductive.lakecursor;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Map;

/** Ordered delivery from the driver's reporting thread. */
final class SparkReports {
    static final ObjectMapper JSON = new ObjectMapper();
    private final ReaderReport.Identity identity;
    private final ReportTransport transport;

    SparkReports(LakecursorSpark.Config config, long started, ReportTransport transport) {
        this.transport = transport;
        this.identity = new ReaderReport.Identity(config.dataset(), config.queryName(), "main", null, "Spark", "Iceberg", started);
    }

    void send(ReaderReport.Kind kind, long time, Map<String, Object> fields) throws IOException {
        transport.send(identity.event(kind, time).putAll(fields).build());
    }
}
