package io.transductive.lakecursor;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** Stable report identity, with connector-specific fields serialized at the transport boundary. */
record ReaderReport(Kind kind, Map<String, Object> fields) {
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

    ReaderReport {
        fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
    }

    ReaderReport without(String field) {
        var copy = new LinkedHashMap<>(fields);
        copy.remove(field);
        return new ReaderReport(kind, copy);
    }

    static final class Builder {
        private final Kind kind;
        private final Map<String, Object> fields = new LinkedHashMap<>();

        private Builder(Identity identity, Kind kind, long time) {
            this.kind = kind;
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
            fields.put(key, value);
            return this;
        }

        Builder putAll(Map<String, Object> measurements) {
            fields.putAll(measurements);
            return this;
        }

        ReaderReport build() { return new ReaderReport(kind, fields); }
    }
}
