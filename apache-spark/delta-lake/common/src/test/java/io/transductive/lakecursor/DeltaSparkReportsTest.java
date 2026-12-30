package io.transductive.lakecursor;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;

import static org.junit.jupiter.api.Assertions.*;

class DeltaSparkReportsTest {
    @Test void boundedWindowPreservesAnOlderReaderAndSendsOnlyNewPositions() throws Exception {
        var events = Collections.synchronizedList(new ArrayList<JsonNode>());
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            try (exchange) {
                events.add(DeltaSparkAdapter.JSON.readTree(exchange.getRequestBody()));
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        String local = "http://127.0.0.1:" + server.getAddress().getPort();
        try (var transport = new ReportTransport(local, DeltaSparkAdapter.JSON::writeValueAsBytes)) {
            var identity = new ReaderReport.Identity("orders", "audit", "main", null, "Spark", "Delta Lake", 1);
            var reports = new DeltaSparkReports(identity, transport, false);
            assertTrue(reports.advance(5, 1_000_000, 2, new LinkedHashMap<>()));
            assertEquals(102, events.size());
            assertEquals("5", events.get(0).required("revision").asText());
            assertEquals("999901", events.get(1).required("revision").asText());
            assertEquals("999900", events.get(1).required("parent").asText());
            assertTrue(events.get(100).required("observed_head").asBoolean());
            assertEquals("consumer.processed", events.get(101).required("type").asText());

            assertTrue(reports.advance(5, 1_000_000, 3, new LinkedHashMap<>()));
            assertFalse(reports.advance(4, 1_000_000, 4, new LinkedHashMap<>()));
            assertFalse(reports.advance(1_000_001, 1_000_000, 5, new LinkedHashMap<>()));
            assertEquals(102, events.size());
            assertTrue(reports.advance(6, 1_000_001, 6, new LinkedHashMap<>()));
            assertEquals(105, events.size());
            assertEquals("6", events.get(102).required("revision").asText());
            assertEquals("1000001", events.get(103).required("revision").asText());
            assertEquals("6", events.get(104).required("revision").asText());
        } finally {
            server.stop(0);
        }
    }
}
