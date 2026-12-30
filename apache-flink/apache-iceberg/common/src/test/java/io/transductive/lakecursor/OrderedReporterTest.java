package io.transductive.lakecursor;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class OrderedReporterTest {
    @Test
    void drainsInOrderAndClosesTransportAfterDelivery() throws Exception {
        var entered = new CountDownLatch(1);
        var proceed = new CountDownLatch(1);
        var closed = new AtomicInteger();
        var observed = new ArrayList<Integer>();
        var failure = new AtomicInteger();
        var worker = new OrderedReporter("reporter-test", closed::incrementAndGet, 1);
        try {
            assertTrue(worker.submit(() -> {
                entered.countDown();
                proceed.await();
                assertEquals(0, closed.get());
                observed.add(1);
            }));
            assertTrue(entered.await(2, TimeUnit.SECONDS));
            assertTrue(worker.submit(() -> observed.add(2)));
            assertFalse(worker.submit(() -> observed.add(3), failure::incrementAndGet));
            assertEquals(1, failure.get());
        } finally {
            proceed.countDown();
            worker.close();
        }
        assertEquals(List.of(1, 2), observed);
        assertEquals(1, closed.get());
    }

    @Test
    void reportEnvelopePreservesIdentityAndOptionalZero() {
        var identity = new ReaderReport.Identity("orders", "reader", "main", "", "Flink", "Iceberg", 10);
        var builder = identity.event(ReaderReport.Kind.PROCESSED, 12).put("processed_bytes", 0L);
        var report = builder.build();
        builder.put("processed_bytes", 500L);
        assertEquals(0L, report.fields().get("processed_bytes"));
        assertEquals("consumer.processed", report.fields().get("type"));
        assertEquals(10L, report.fields().get("run_started_ms"));
        var reduced = report.without("processed_bytes");
        assertEquals(report.fields().get("event_id"), reduced.fields().get("event_id"));
        assertFalse(reduced.fields().containsKey("processed_bytes"));
    }

    @Test
    void reportMeasurementsCannotChangeIdentityOrMutateQueuedPayload() {
        var identity = new ReaderReport.Identity("orders", "reader", "main", null, "Spark", "Iceberg", 10);
        var batch = new LinkedHashMap<String, Object>();
        batch.put("records", 100L);
        var builder = identity.event(ReaderReport.Kind.PROGRESS, 12).put("spark_batch", batch);
        assertThrows(IllegalArgumentException.class, () -> builder.put("event_id", "replacement"));
        assertThrows(IllegalArgumentException.class, () -> builder.putAll(Map.of("instance", "replacement")));
        var event = builder.build();
        assertThrows(IllegalArgumentException.class, () -> event.without("type"));
        batch.put("records", 200L);
        assertEquals(Map.of("records", 100L), event.fields().get("spark_batch"));
    }
}
