package io.transductive.lakecursor;

import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.*;

class HudiSparkReportsTest {
    private static final String FIRST = "20261212110001000";
    private static final String CLEAN = "20261212110002000";
    private static final String LAST = "20261212110003000";

    @Test
    void completionBoundariesExcludeMaintenanceAndDoNotInventArchivedHistory() {
        var timeline = new HudiTimeline(new TreeSet<>(Set.of(LAST, FIRST)), Set.of(FIRST, CLEAN, LAST));
        assertEquals(LAST, timeline.head());
        assertEquals(FIRST, timeline.through(CLEAN));
        assertEquals(LAST, timeline.through(LAST));
        assertNull(timeline.through("20261212110000000"));
        assertNull(timeline.through("earliest"));
        assertNull(timeline.revisions().lower(FIRST));
    }

    @Test
    void onlyReadHudiCompletionOffsetStrings() throws Exception {
        assertEquals(FIRST, Hudi35Adapter.offset("{\"offsetCommitTime\":\"" + FIRST + "\"}"));
        assertNull(Hudi35Adapter.offset("{\"offsetCommitTime\":" + FIRST + "}"));
        assertNull(Hudi35Adapter.offset("{\"offsetCommitTime\":\"00000000000000\"}"));
        assertNull(Hudi35Adapter.offset("{\"snapshot_id\":123}"));
        assertNull(Hudi35Adapter.offset(null));
    }

    @Test
    void rejectCredentialsInEndpoint() {
        assertThrows(IllegalArgumentException.class, () -> new LakecursorHudiSpark.Config(
                "http://user:password@localhost", "rollup", "/table", "orders", false));
    }
}
