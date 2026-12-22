package io.transductive.lakecursor;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Stable report identity, with connector-specific fields serialized at the transport boundary. */
final class ReaderReport {
    private static final Set<String> IDENTITY_FIELDS = Set.of(
            "type", "event_id", "timestamp_ms", "run_started_ms", "dataset", "consumer",
            "reference", "instance", "engine", "format");

    /** Immutable split measurements with optional per-worker detail. */
    interface SplitDetail { Map<String, Object> fields(boolean includeWorkers); }

    private final Map<String, Object> fields;

    enum Kind {
        OBSERVED("revision.observed"),
        PROGRESS("consumer.progress"),
        PROCESSED("consumer.processed"),
        CHECKPOINT("consumer.checkpoint");

        private final String wireName;
        Kind(String wireName) { this.wireName = wireName; }
    }

    record Identity(String dataset, String consumer, String reference, String instance,
                    String engine, String format, long runStartedMs) {
        Builder event(Kind kind, long time) {
            return new Builder(this, kind, time);
        }

        Builder event(Kind kind) { return event(kind, System.currentTimeMillis()); }
    }

    private ReaderReport(Map<String, Object> fields) {
        this.fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
    }

    Map<String, Object> fields() { return fields; }

    ReaderReport without(String field) {
        requireMeasurement(field);
        var copy = new LinkedHashMap<>(fields);
        copy.remove(field);
        return new ReaderReport(copy);
    }

    private static void requireMeasurement(String field) {
        if (IDENTITY_FIELDS.contains(field)) {
            throw new IllegalArgumentException("Cannot change report identity field: " + field);
        }
    }

    // Snapshot measurement collections before handing the report to the sender.
    private static Object snapshot(Object value) {
        if (value instanceof Map<?, ?> map) {
            var copy = new LinkedHashMap<>();
            map.forEach((key, item) -> copy.put(key, snapshot(item)));
            return Collections.unmodifiableMap(copy);
        }
        if (value instanceof List<?> list) {
            return list.stream().map(ReaderReport::snapshot).toList();
        }
        return value;
    }

    static final class Builder {
        private final Map<String, Object> fields = new LinkedHashMap<>();

        private Builder(Identity identity, Kind kind, long time) {
            fields.put("type", kind.wireName);
            fields.put("event_id", UUID.randomUUID().toString());
            fields.put("timestamp_ms", time);
            fields.put("run_started_ms", identity.runStartedMs());
            fields.put("dataset", identity.dataset());
            fields.put("consumer", identity.consumer());
            fields.put("reference", identity.reference());
            if (identity.instance() != null) fields.put("instance", identity.instance());
            fields.put("engine", identity.engine());
            fields.put("format", identity.format());
        }

        Builder put(String key, Object value) {
            requireMeasurement(key);
            fields.put(key, snapshot(value));
            return this;
        }

        Builder putAll(Map<String, Object> measurements) {
            measurements.keySet().forEach(ReaderReport::requireMeasurement);
            measurements.forEach(this::put);
            return this;
        }

        ReaderReport build() { return new ReaderReport(fields); }
    }
}
