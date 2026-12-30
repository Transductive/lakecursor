package io.transductive.lakecursor;

import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.source.ScanContext;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;

import java.lang.reflect.Field;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Iceberg / Flink 2.x compatibility boundary. The public assignment callback omits the
 * scan range and never fires for empty scans. Read the original planner's already loaded metadata.
 * Never change the source, run another scan, or refresh the catalog.
 */
final class IcebergPlans {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(IcebergPlans.class);
    private final Table table;
    private final AtomicReference<?> position;

    private final String reference;
    private Long lastHead;
    private boolean headAvailable = true;
    private static final int LOOKAHEAD = 100;
    private final LinkedHashSet<Long> ahead = new LinkedHashSet<>();

    IcebergPlans(Object enumerator, String expectedBranch) throws ReflectiveOperationException {
        Object planner = read(enumerator, "splitPlanner");
        table = (Table) read(planner, "table");
        String branch = ((ScanContext) read(planner, "scanContext")).branch();
        reference = branch == null || branch.isEmpty() ? "main" : branch;
        if (expectedBranch != null && !reference.equals(expectedBranch)) {
            throw new IllegalArgumentException("Lakecursor reference does not match the Iceberg source branch");
        }
        position = (AtomicReference<?>) read(enumerator, "enumeratorPosition");
    }

    LakecursorClient.Config identify(String endpoint, String consumer) {
        String name = table.name();
        // Filesystem loaders can return a URI (possibly with credentials) as their table name.
        if (!ReaderNames.catalogName(name)) name = "iceberg." + Objects.requireNonNull(table.uuid());
        return new LakecursorClient.Config(endpoint, name, consumer, reference);
    }

    // Results and positions first appear on discovery. Cache per coordinator, never
    // in a static map retaining a job class loader across redeployments.
    private final Map<Class<?>, Map<String, Field>> fields = new HashMap<>();

    private Object read(Object owner, String name) throws ReflectiveOperationException {
        var type = owner.getClass();
        var members = fields.computeIfAbsent(type, ignored -> new HashMap<>());
        Field field = members.get(name);
        if (field == null) {
            field = type.getDeclaredField(name);
            field.setAccessible(true);
            members.put(name, field);
        }
        return field.get(owner);
    }

    @SuppressWarnings("unchecked")
    void discovered(Object result, LakecursorClient client, SplitTracker tracker)
            throws ReflectiveOperationException {
        Object from = read(result, "fromPosition");
        // The enumerator discards overlapping planning results with a stale start position.
        if (!Objects.equals(from, position.get())) return;
        Long start = from == null ? null : (Long) read(from, "snapshotId");
        Long end = (Long) read(read(result, "toPosition"), "snapshotId");
        // Iceberg refreshes this table before limiting the scan to max-planning-snapshot-count.
        // Even an empty poll can tell us the branch head, never worker completion.
        if (headAvailable) {
            try {
                Snapshot head = "main".equals(reference) ? table.currentSnapshot() : table.snapshot(reference);
                if (head != null && !Objects.equals(lastHead, head.snapshotId())) {
                    observeHead(client, head, end);
                } else if (head != null) {
                    client.retryHead();
                }
            } catch (LinkageError unavailable) {
                // A missing head API cannot invalidate known split boundaries.
                headAvailable = false;
                LOG.warn(
                        "Iceberg head lookup unavailable. Lakecursor will report only confirmed plans.");
            } catch (RuntimeException transientFailure) {
                // Retry on the next poll. Never substitute a plan end for the table head.
                LOG.debug("Skipping Iceberg head observation ({})", transientFailure.getClass().getSimpleName());
            }
        }
        if (end == null || end.equals(start)) return;
        var splits = (Collection<IcebergSourceSplit>) read(result, "splits");
        var snapshots = new ArrayDeque<Snapshot>();
        for (Long id = end; id != null && !id.equals(start); ) {
            Snapshot snapshot = table.snapshot(id);
            if (snapshot == null) break;
            snapshots.addFirst(snapshot);
            if (from == null) break; // Initial full scan or exclusive starting cursor.
            id = snapshot.parentId();
        }
        if (snapshots.isEmpty()) throw new IllegalStateException("Missing planned snapshot");
        for (var snapshot : snapshots) {
            if (!ahead.remove(snapshot.snapshotId())) observe(client, snapshot, false);
        }
        if (from == null && splits.isEmpty()) return; // Starting cursor is not completed work.
        if (snapshots.size() > 1 && separate(snapshots, splits, tracker)) return;
        // Unknown sequence numbers or mixed files: the only provable boundary is the range end.
        tracker.plan(end.toString(), splits.stream().map(IcebergSplitIds::workerId).toList());
    }

    private void observeHead(LakecursorClient client, Snapshot head, Long end) {
        // Send the actual pointer first. Fill a bounded gap from cached metadata so
        // a limited scan can still measure lag without issuing another table scan.
        observe(client, head, true);
        ahead.add(head.snapshotId());
        Snapshot cursor = head;
        for (int n = 1; n < LOOKAHEAD && !Objects.equals(end, cursor.snapshotId()); n++) {
            Long parent = cursor.parentId();
            if (parent == null || parent.equals(end) || parent.equals(lastHead) || ahead.contains(parent)) break;
            cursor = table.snapshot(parent);
            if (cursor == null) break;
            observe(client, cursor, false);
            ahead.add(parent);
        }
        while (ahead.size() > LOOKAHEAD) ahead.remove(ahead.iterator().next());
        lastHead = head.snapshotId();
    }

    private static void observe(LakecursorClient client, Snapshot snapshot, boolean head) {
        var summary = snapshot.summary();
        client.observed(new LakecursorClient.Snapshot(
                Long.toString(snapshot.snapshotId()),
                snapshot.parentId() == null ? null : snapshot.parentId().toString(),
                snapshot.timestampMillis(), snapshot.operation(),
                count(summary, "added-files-size"), count(summary, "added-records"),
                count(summary, "added-data-files")), head);
    }

    private static Long count(Map<String, String> summary, String key) {
        String value = summary.get(key);
        return value == null ? null : Long.valueOf(value);
    }

    private static boolean separate(Collection<Snapshot> snapshots,
                                    Collection<IcebergSourceSplit> splits, SplitTracker tracker) {
        Map<Long, List<String>> groups = new HashMap<>();
        for (Snapshot s : snapshots) {
            if (s.sequenceNumber() <= 0 || groups.put(s.sequenceNumber(), new ArrayList<>()) != null) {
                return false;
            }
        }
        for (var split : splits) {
            List<String> group = null;
            for (var task : split.task().files()) {
                var origin = groups.get(task.file().fileSequenceNumber());
                if (origin == null || (group != null && group != origin)) return false;
                group = origin;
            }
            if (group == null) return false;
            group.add(IcebergSplitIds.workerId(split));
        }
        for (Snapshot s : snapshots) {
            tracker.plan(Long.toString(s.snapshotId()), groups.get(s.sequenceNumber()));
        }
        return true;
    }
}
