package io.transductive.lakewatch;

import com.sun.net.httpserver.HttpServer;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

class LakewatchFlinkTest {
    @Test
    void completedBarrierUsesItsOwnSnapshot() {
        var barriers = new LakewatchFlink.Barriers();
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
            var config = new LakewatchClient.Config("http://127.0.0.1:" + server.getAddress().getPort(),
                    "sales.orders", "quoted \"reader\"", "main");
            String id = "9223372036854775806";
            try (var client = new LakewatchClient(config, "subtask-0")) {
                client.observed(new LakewatchClient.Snapshot(id, null, 123, "append", 100L, 2L, 1L), true);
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
