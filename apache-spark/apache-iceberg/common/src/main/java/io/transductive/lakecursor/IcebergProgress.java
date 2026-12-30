package io.transductive.lakecursor;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;

/** Interpret Iceberg 1.10's exclusive file positions without looking at rows or manifests. */
final class IcebergProgress {
    record Offset(long snapshot, long position) {
        static Offset parse(String value) throws IOException {
            if (value == null) return null;
            var json = SparkReports.JSON.readTree(value);
            var id = json.path("snapshot_id");
            var index = json.path("position");
            if (!json.path("version").isIntegralNumber() || !json.path("version").canConvertToInt()
                    || json.path("version").intValue() != 1
                    || !id.isIntegralNumber() || !id.canConvertToLong() || id.longValue() < 0
                    || !index.isIntegralNumber() || !index.canConvertToLong() || index.longValue() < 0
                    || !json.path("scan_all_files").isBoolean() || json.path("scan_all_files").booleanValue()) {
                return null;
            }
            return new Offset(id.longValue(), index.longValue());
        }

        boolean complete(String addedFiles) {
            return position > 0 && addedFiles != null && position == Long.parseLong(addedFiles);
        }
    }

    private static final int HISTORY = 100;
    private final Table table;
    private final SparkReports reports;
    private final boolean checkpoints;
    private final LinkedHashSet<Long> observed = new LinkedHashSet<>();
    private Long lastHead;
    private String processed;
    private Offset lastEnd;

    IcebergProgress(Table table, SparkReports reports, boolean checkpoints) {
        this.table = table;
        this.reports = reports;
        this.checkpoints = checkpoints;
    }

    void advance(Offset start, Offset end, long time, Map<String, Object> batch) throws IOException {
        if (end.equals(start) || end.equals(lastEnd)) return;
        // Spark's admission-controlled end can be far behind the table head.
        // Refresh the driver metadata only on an advancing micro-batch.
        table.refresh();
        Snapshot snapshot = table.snapshot(end.snapshot());
        if (snapshot == null || !"append".equals(snapshot.operation())) return;
        Snapshot head = table.currentSnapshot();
        if (head == null) return;
        if (!Objects.equals(lastHead, head.snapshotId())) {
            long observedAt = System.currentTimeMillis();
            int remaining = HISTORY;
            for (Snapshot s = head; s != null && remaining-- > 0; s = parent(s)) {
                if (s != head && observed.contains(s.snapshotId())) break;
                observe(s, s == head, observedAt);
                if (s.snapshotId() == end.snapshot()) break;
            }
            lastHead = head.snapshotId();
        }
        if (!observed.contains(snapshot.snapshotId())) observe(snapshot, false, time);

        String added = snapshot.summary().get("added-data-files");
        if (added != null && end.position() > Long.parseLong(added)) return;
        batch.put("revision", Long.toString(end.snapshot()));
        batch.put("file_position", end.position());
        count(batch, "added_files", added);
        boolean finished = end.complete(added);
        Snapshot through = finished ? snapshot : crossedAppend(start, snapshot);
        if (through != null && !Long.toString(through.snapshotId()).equals(processed)) {
            String revision = Long.toString(through.snapshotId());
            reports.send(ReaderReport.Kind.PROCESSED, time, finished
                    ? Map.of("revision", revision, "spark_batch", batch)
                    : Map.of("revision", revision));
            if (checkpoints) reports.send(ReaderReport.Kind.CHECKPOINT, time, Map.of("revision", revision));
            processed = revision;
        }
        if (!finished) {
            reports.send(ReaderReport.Kind.PROGRESS, time, Map.of(
                    "current", Long.toString(end.snapshot()), "spark_batch", batch));
        }
        lastEnd = end;
    }

    // A batch may finish A and stop partway through B (even at B's position zero).
    // Only credit an earlier append when both offsets establish the traversal.
    private Snapshot crossedAppend(Offset start, Snapshot end) {
        if (start == null || start.snapshot() == end.snapshotId()) return null;
        Snapshot previous = null;
        Snapshot cursor = end;
        for (int i = 0; i < HISTORY; i++) {
            cursor = parent(cursor);
            if (cursor == null) return null;
            if (previous == null && "append".equals(cursor.operation())) previous = cursor;
            if (cursor.snapshotId() == start.snapshot()) {
                // Spark may restart with the previous run's fully consumed offset.
                // The new run did no work on that snapshot.
                if (previous == cursor) {
                    String files = cursor.summary().get("added-data-files");
                    if (files == null || start.position() >= Long.parseLong(files)) return null;
                }
                return previous;
            }
        }
        return null;
    }

    private Snapshot parent(Snapshot s) {
        return s.parentId() == null ? null : table.snapshot(s.parentId());
    }

    private void observe(Snapshot snapshot, boolean head, long time) throws IOException {
        var fields = new LinkedHashMap<String, Object>();
        fields.put("revision", Long.toString(snapshot.snapshotId()));
        if (snapshot.parentId() != null) fields.put("parent", snapshot.parentId().toString());
        else fields.put("root", true);
        fields.put("observed_head", head);
        fields.put("committed_at_ms", snapshot.timestampMillis());
        fields.put("operation", snapshot.operation());
        var summary = snapshot.summary();
        count(fields, "files", summary.get("added-data-files"));
        count(fields, "records", summary.get("added-records"));
        count(fields, "bytes", summary.get("added-files-size"));
        reports.send(ReaderReport.Kind.OBSERVED, time, fields);
        observed.add(snapshot.snapshotId());
        if (observed.size() > HISTORY) observed.remove(observed.iterator().next());
    }

    private static void count(Map<String, Object> fields, String key, String value) {
        if (value != null) fields.put(key, Long.parseLong(value));
    }
}
