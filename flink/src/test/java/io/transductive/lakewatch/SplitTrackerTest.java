package io.transductive.lakewatch;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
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
    void rescalingRestoresWorkWithoutPreservingWorkerOwnership() throws Exception {
        tracker.plan("7", List.of("file-A", "file-B", "file-C"));
        tracker.assign(2, "file-A");
        tracker.assign(3, "file-B");
        var mapper = new ObjectMapper();
        String saved = mapper.writeValueAsString(tracker.snapshot());
        assertFalse(saved.contains("file-"));
        var restored = new SplitTracker(done::add);
        restored.restore(mapper.readValue(saved, SplitTracker.State.class));
        assertTrue(restored.takeProgress().workers().isEmpty());
        restored.acknowledge(0, "file-C"); // Was never assigned.
        restored.acknowledge(0, "file-A");
        restored.assign(0, "file-C");
        restored.acknowledge(0, "file-B");
        var state = restored.takeProgress();
        assertEquals(2, state.finished());
        assertEquals(3, state.workers().get(0).split());
        restored.acknowledge(0, "file-C");
        assertEquals("7", restored.processed());
        assertEquals(1, done.size());
        assertEquals(3, done.get(0).workers().get(0).completed());
    }
}
