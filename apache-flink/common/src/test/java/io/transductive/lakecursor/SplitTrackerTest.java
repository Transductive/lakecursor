package io.transductive.lakecursor;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SplitTrackerTest {
    private final List<SplitTracker.Progress> done = new ArrayList<>();
    private final SplitTracker tracker = new SplitTracker(done::add);

    @Test
    void laterSnapshotsAndEmptyScansWaitForTheSlowestOpenSplit() {
        tracker.plan("101", List.of("slow", "fast"));
        tracker.plan("102", List.of("later"));
        tracker.plan("103", List.of());
        tracker.assign(0, "slow");
        tracker.assign(1, "fast");
        tracker.acknowledge(1, "fast");
        tracker.assign(1, "later");
        var progress = tracker.takeProgress();
        assertEquals("101", progress.revision());
        assertEquals(1, progress.finished());
        assertEquals("102", progress.workers().get(1).current());
        assertNull(tracker.takeProgress());
        tracker.acknowledge(1, "later");
        tracker.acknowledge(1, "later");
        assertNull(tracker.processed());
        tracker.acknowledge(0, "slow");
        assertEquals(List.of("101", "102", "103"),
                done.stream().map(SplitTracker.Progress::revision).toList());
        assertNull(tracker.takeProgress());
    }

    @Test
    void ignoresStaleAndDuplicateCompletionsAfterReturn() {
        tracker.plan("12", List.of("file-A"));
        tracker.assign(3, "file-A");
        tracker.returned(3, "file-A");
        tracker.acknowledge(3, "file-A");
        tracker.assign(1, "file-A");
        tracker.acknowledge(3, "file-A");
        assertTrue(done.isEmpty());
        tracker.acknowledge(1, "file-A");
        tracker.acknowledge(1, "file-A");
        assertEquals(1, done.size());
        assertEquals(1, done.get(0).finished());
    }

    @Test
    void restoreWaitsForReadersAndUnassignedIcebergSplits() {
        tracker.beginRestore(2, List.of("waiting"));
        tracker.plan("8", List.of("new"));
        tracker.request(0, List.of()); // No restored work on worker 0.
        tracker.assign(0, "new");
        tracker.request(0, List.of("new"));
        tracker.request(1, List.of("old-A"));
        tracker.assign(1, "waiting");
        tracker.request(1, List.of("old-B")); // Rescaled onto the same worker.
        tracker.request(0, List.of("waiting")); // Wrong owner.
        assertNull(tracker.takeProgress());
        assertNull(tracker.processed());
        tracker.request(1, List.of("waiting"));
        assertEquals("8", tracker.processed());
        assertEquals(1, done.size());
        assertEquals(1, done.get(0).total());
    }

    @Test
    void restoreDoesNotInferCompletionFromTheEnumerationCursor() {
        tracker.beginRestore(2, List.of());
        tracker.request(0, List.of());
        tracker.request(1, List.of("inherited"));
        tracker.plan("9", List.of("first", "second"));
        tracker.assign(0, "first");
        tracker.assign(1, "second");
        tracker.request(0, List.of("first"));
        assertNull(tracker.processed());
        assertNull(tracker.takeProgress());
        tracker.request(1, List.of("second"));
        assertEquals("9", tracker.processed());
    }
}
