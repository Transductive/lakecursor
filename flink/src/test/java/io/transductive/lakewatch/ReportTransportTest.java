package io.transductive.lakewatch;

import com.sun.net.httpserver.HttpServer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class ReportTransportTest {
    @Test void endpointsSelectOneTransport() {
        assertEquals("grpc://lakewatch:50051", ReportTransport.endpoint("lakewatch").toString());
        assertEquals("grpc://lakewatch:5432", ReportTransport.endpoint("lakewatch:5432").toString());
        assertEquals("grpcs://host:443", ReportTransport.endpoint("grpcs://host").toString());
        assertEquals("https://host/lw/", ReportTransport.endpoint("https://host/lw").toString());
        for (String invalid : List.of("grpc://x:y@host", "host/path", "grpc://host?token=abc",
                "grpc://host#token", "grpc://host:0", "host:99999", "ftp://host")) {
            assertThrows(IllegalArgumentException.class, () -> ReportTransport.endpoint(invalid));
        }
    }

    @Test void optInClientLimitUsesPositiveByteCounts() throws Exception {
        assertEquals(1024L, ReportSettings.read(Map.of("LAKEWATCH_MAX_REPORT_BYTES", "1024")).maxReportBytes());
        for (String invalid : List.of("0", "-1", "1MB", "4294967296")) {
            assertThrows(java.io.IOException.class,
                    () -> ReportSettings.read(Map.of("LAKEWATCH_MAX_REPORT_BYTES", invalid)));
        }
    }

    @Test void protobufPreservesOptionalZerosAndOpaqueIds() {
        var event = ReportTransport.protobuf(Map.of("type", "consumer.processed",
                "revision", "9223372036854775807", "processed_bytes", 0L,
                "spark_batch", Map.of("batch_id", 7L, "file_position", 0L, "input_rows_per_second", 0.5)));
        assertEquals("consumer.processed", event.getKind());
        assertEquals("9223372036854775807", event.getRevision());
        assertTrue(event.hasProcessedBytes());
        assertFalse(event.hasProcessedRecords());
        assertTrue(event.getSparkBatch().hasFilePosition());
        assertFalse(event.getSparkBatch().hasInputRows());
        assertEquals(0.5, event.getSparkBatch().getInputRowsPerSecond());
    }

    @Test void oversizedReportsKeepPointerAndCountsUnderTheSameId() throws Exception {
        var requests = new CopyOnWriteArrayList<byte[]>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            try (exchange) {
                requests.add(exchange.getRequestBody().readAllBytes());
                exchange.sendResponseHeaders(requests.size() == 1 ? 413 : 200, -1);
            }
        });
        server.start();
        var json = new ObjectMapper();
        try (var transport = new ReportTransport("http://127.0.0.1:" + server.getAddress().getPort(),
                json::writeValueAsBytes)) {
            var splits = new SplitTracker.Progress("7", 4, 1,
                    List.of(new SplitTracker.Worker(0, "7", 2, "7", 1, 1)));
            transport.send(Map.of("type", "consumer.progress", "event_id", "same",
                    "current", "7", "split_progress", splits));
            assertEquals(2, requests.size());
            assertEquals(1, json.readTree(requests.get(0)).at("/split_progress/workers").size());
            var summary = json.readTree(requests.get(1));
            assertEquals("same", summary.required("event_id").asText());
            assertEquals("7", summary.required("current").asText());
            assertEquals(4, summary.at("/split_progress/total").asInt());
            assertEquals(1, summary.at("/split_progress/finished").asInt());
            assertTrue(summary.required("split_progress").required("workers").isEmpty());
        } finally {
            server.stop(0);
        }
    }
}
