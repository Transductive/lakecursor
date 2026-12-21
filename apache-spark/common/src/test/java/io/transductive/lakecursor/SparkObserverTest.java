package io.transductive.lakecursor;

import org.apache.spark.sql.streaming.SourceProgress;
import org.apache.spark.sql.streaming.StreamingQueryListener.*;
import org.apache.spark.sql.streaming.StreamingQueryProgress;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

/** Run the same listener contract against each module's actual Spark dependencies. */
class SparkObserverTest {
    private static final String TIME = "2026-01-01T00:00:00Z";
    private final UUID query = UUID.randomUUID();
    private final List<String> accepted = new ArrayList<>();

    private SparkObserver observer(boolean single) {
        return new SparkObserver("orders", single, "source@", new ReportTransport("localhost", value -> null),
                (started, transport) -> (start, end, time, metrics) -> {
                    if ("unsupported".equals(end)) throw new NoSuchMethodError();
                    if ("unconfirmed".equals(end)) return false;
                    accepted.add(end + "/" + metrics.get("batch_id"));
                    return true;
                });
    }

    private QueryProgressEvent batch(UUID run, long number, String start, String end, String... names) {
        var sources = new SourceProgress[names.length];
        for (int i = 0; i < names.length; i++) {
            sources[i] = new SourceProgress(names[i], start, end, null, 3, 2, 4, Map.of());
        }
        return new QueryProgressEvent(new StreamingQueryProgress(query, run, "orders", TIME, number, 10L,
                Map.of(), Map.of(), null, sources, null, Map.of()));
    }

    @Test void onlyMatchingAdvancingSingleSourceBatchesAreReportedOncePerRun() {
        UUID first = UUID.randomUUID(), next = UUID.randomUUID();
        try (var listener = observer(false)) {
            listener.onQueryStarted(new QueryStartedEvent(query, first, "other", TIME));
            listener.onQueryProgress(batch(first, 1, "0", "ignored", "source@1"));
            listener.onQueryStarted(new QueryStartedEvent(query, first, "orders", TIME));
            listener.onQueryProgress(batch(first, 1, "0", "1", "other@1"));
            listener.onQueryProgress(batch(first, 1, "0", "1", "source@1", "source@2"));
            listener.onQueryProgress(batch(first, 1, "1", "1", "source@1"));
            listener.onQueryProgress(batch(first, 1, "0", "unsupported", "source@1"));
            listener.onQueryProgress(batch(first, 1, "0", "unconfirmed", "source@1"));
            listener.onQueryProgress(batch(first, 1, "0", "ok", "source@1"));
            listener.onQueryProgress(batch(first, 1, "0", "duplicate", "source@1"));
            listener.onQueryStarted(new QueryStartedEvent(query, next, "orders", TIME));
            listener.onQueryTerminated(new QueryTerminatedEvent(query, first, scala.Option.empty()));
            listener.onQueryProgress(batch(first, 2, "1", "stale", "source@1"));
            listener.onQueryProgress(batch(next, 0, "0", "restart", "source@2"));
        }
        assertEquals(List.of("ok/1", "restart/0"), accepted);
    }

    @Test void singleRunDrainsReportsAndIgnoresTheNextExecution() {
        UUID first = UUID.randomUUID(), next = UUID.randomUUID();
        try (var listener = observer(true)) {
            listener.onQueryStarted(new QueryStartedEvent(query, first, "orders", TIME));
            listener.onQueryProgress(batch(first, 7, "6", "7", "source@1"));
            listener.onQueryTerminated(new QueryTerminatedEvent(query, first, scala.Option.empty()));
            listener.onQueryStarted(new QueryStartedEvent(query, next, "orders", TIME));
            listener.onQueryProgress(batch(next, 8, "7", "8", "source@2"));
        }
        assertEquals(List.of("7/7"), accepted);
    }
}
