package io.transductive.lakecursor;

import com.sun.net.httpserver.HttpServer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class LakecursorFlinkTest {
    @Test
    void onlyCatalogIdentifiersBecomeDatasetNames() {
        assertTrue(ReaderNames.catalogName("prod.sales.orders_v2"));
        assertFalse(ReaderNames.catalogName("s3://warehouse/bucket/orders"));
        assertFalse(ReaderNames.catalogName("file:/tmp/orders"));
        assertFalse(ReaderNames.catalogName("C:\\warehouse\\orders"));
        assertFalse(ReaderNames.catalogName("orders?token=value"));
    }

    @Test
    void completedBarrierUsesItsOwnSnapshot() {
        var barriers = new CheckpointBarriers();
        barriers.capture(1, "a");
        barriers.capture(2, "b");
        assertEquals("a", barriers.complete(1));
        assertEquals("b", barriers.complete(2));
        barriers.capture(3, "b");
        assertNull(barriers.complete(3));
        barriers.capture(4, "c");
        barriers.capture(5, "d");
        assertEquals("d", barriers.complete(5));
        assertNull(barriers.complete(4));
        barriers.capture(6, "e");
        barriers.abort(6);
        assertNull(barriers.complete(6));
    }

    @Test
    void failedHeadRetriesOnlyOnPollAndKeepsItsIdentity() throws Exception {
        var requests = new CopyOnWriteArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            try (exchange) {
                requests.add(new String(exchange.getRequestBody().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                exchange.sendResponseHeaders(requests.size() == 1 ? 503 : 200, -1);
            }
        });
        server.start();
        var config = new LakecursorClient.Config("127.0.0.1:" + server.getAddress().getPort(),
                "orders", "retry", "main");
        try (var client = new LakecursorClient(config, "")) {
            client.observed(new LakecursorClient.Snapshot("42", null, 123, "append", 10L, 1L, 1L), true);
            long deadline = System.nanoTime() + 5_000_000_000L;
            while (requests.size() < 2 && System.nanoTime() < deadline) {
                client.retryHead();
                Thread.sleep(10);
            }
            for (int poll = 0; poll < 100; poll++) client.retryHead();
        } finally {
            server.stop(0);
        }
        assertEquals(2, requests.size());
        assertEquals(requests.get(0), requests.get(1));
    }

    @Test
    void sendsOrderedMetadataWithStableIdsOnRetry() throws Exception {
        var json = new ObjectMapper();
        var events = new CopyOnWriteArrayList<JsonNode>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events", exchange -> {
            try (exchange) {
                events.add(json.readTree(exchange.getRequestBody()));
                if (events.size() == 1) return; // Simulate losing the acknowledgement.
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        try {
            var config = new LakecursorClient.Config("http://127.0.0.1:" + server.getAddress().getPort(),
                    "sales.orders", "quoted \"reader\"", "main");
            String id = "9223372036854775806";
            try (var client = new LakecursorClient(config, "subtask-0")) {
                client.observed(new LakecursorClient.Snapshot(id, null, 123, "append", 100L, 2L, 1L), true);
                client.progress(id, null);
                client.processed(id, 100L, 2L, 150L);
                client.checkpoint(id);
            }
            assertEquals(5, events.size());
            assertEquals(events.get(0), events.get(1));
            var kinds = new ArrayList<String>();
            long start = events.get(0).required("run_started_ms").longValue();
            assertTrue(start > 0);
            for (var event : events.subList(1, events.size())) {
                assertEquals(start, event.required("run_started_ms").longValue());
                assertTrue(start <= event.required("timestamp_ms").longValue());
                kinds.add(event.required("type").asText());
                assertEquals(config.consumer(), event.required("consumer").asText());
                assertEquals("subtask-0", event.required("instance").asText());
            }
            assertEquals(List.of("revision.observed", "consumer.progress",
                    "consumer.processed", "consumer.checkpoint"), kinds);
            assertEquals(id, events.get(3).required("revision").asText());
            assertEquals(2L, events.get(3).required("processed_records").longValue());
            assertFalse(events.get(4).has("processed_records"));
        } finally {
            server.stop(0);
        }
    }
}
