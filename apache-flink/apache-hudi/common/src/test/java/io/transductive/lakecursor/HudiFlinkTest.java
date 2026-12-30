package io.transductive.lakecursor;

import org.apache.hudi.source.split.SplitRequestEvent;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class HudiFlinkTest {
    @Test void credentialsStayOutOfTheJob() {
        assertThrows(IllegalArgumentException.class,
                () -> new LakecursorHudiFlink.Config("http://user:pass@host", "orders", "audit"));
        assertThrows(IllegalArgumentException.class,
                () -> new LakecursorHudiFlink.Config("https://host/path", "", "audit"));
    }

    @Test void assignmentAndOutOfOrderFinishesDoNotAdvanceTheBoundary() {
        var done = new ArrayList<SplitTracker.Progress>();
        var tracker = new SplitTracker(done::add);
        tracker.plan("20260101000001000", List.of("0:a", "1:b"));
        tracker.plan("20260101000002000", List.of("2:c"));
        tracker.assign(0, "0:a");
        tracker.assign(1, "1:b");
        tracker.request(1, new SplitRequestEvent(List.of("1:b")).finishedSplitIds());
        tracker.assign(1, "2:c");
        tracker.request(1, new SplitRequestEvent(List.of("2:c")).finishedSplitIds());
        assertTrue(done.isEmpty());
        assertNull(tracker.processed());
        assertEquals(1, tracker.takeProgress().finished());
        assertNull(tracker.takeProgress(), "Unchanged readers must not emit heartbeats");
        tracker.returned(0, "0:a");
        tracker.assign(1, "0:a");
        tracker.request(0, new SplitRequestEvent(List.of("0:a")).finishedSplitIds());
        assertTrue(done.isEmpty());
        tracker.request(1, new SplitRequestEvent(List.of("0:a")).finishedSplitIds());
        assertEquals(List.of("20260101000001000", "20260101000002000"),
                done.stream().map(SplitTracker.Progress::revision).toList());
    }

    @Test void restoredWorkMustDrainBeforeFreshBatchesAdvance() {
        var done = new ArrayList<SplitTracker.Progress>();
        var tracker = new SplitTracker(done::add);
        tracker.beginRestore(2, List.of("pending"));
        tracker.request(1, new SplitRequestEvent().finishedSplitIds());
        tracker.plan("20260101000002000", List.of("fresh"));
        tracker.assign(1, "fresh");
        tracker.request(1, List.of("fresh"));
        assertTrue(done.isEmpty());
        tracker.assign(0, "pending");
        tracker.request(0, List.of("pending"));
        assertEquals(1, done.size());
        assertEquals("20260101000002000", tracker.processed());
    }

    @Test void aReusedSplitNumberAndFileIdCannotCompleteTwoBatches() {
        var tracker = new SplitTracker(ignored -> fail("Overlap must not advance processing"));
        tracker.beginRestore(1, List.of("0:file"));
        assertThrows(IllegalStateException.class,
                () -> tracker.plan("20260101000002000", List.of("0:file")));
        assertNull(tracker.processed());
    }
}
