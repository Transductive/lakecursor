package io.transductive.lakecursor;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class DeltaSparkAdapterTest {
    private static final String END = """
            {"sourceVersion":1,"reservoirId":"table","reservoirVersion":8,"index":-1,"isStartingVersion":false}
            """;

    @Test void nextVersionMeansPreviousCommitIsComplete() throws Exception {
        assertEquals(new DeltaSparkAdapter.Boundary("table", 7), DeltaSparkAdapter.boundary(END));
        assertEquals(0, DeltaSparkAdapter.boundary(END.replace(":8", ":1")).through());
        assertEquals(9_007_199_254_740_992L,
                DeltaSparkAdapter.boundary(END.replace(":8", ":9007199254740993")).through());
    }

    @Test void partialSnapshotsAndSchemaBarriersNeverAdvance() throws Exception {
        assertNull(DeltaSparkAdapter.boundary(END.replace("false", "true")));
        assertNull(DeltaSparkAdapter.boundary(END.replace("-1", "0")));
        assertNull(DeltaSparkAdapter.boundary(END.replace("-1", "41")));
        assertNull(DeltaSparkAdapter.boundary(END.replace("-1", "-20").replace(":1,", ":3,")));
        assertNull(DeltaSparkAdapter.boundary(END.replace(":8", ":0")));
    }

    @Test void ignoreUnknownFormatsAndInvalidFields() throws Exception {
        assertNull(DeltaSparkAdapter.boundary(null));
        assertNull(DeltaSparkAdapter.boundary("{}"));
        assertNull(DeltaSparkAdapter.boundary(END.replace("table", "")));
        assertNull(DeltaSparkAdapter.boundary(END.replace(":1,", ":4,")));
        assertNull(DeltaSparkAdapter.boundary(END.replace("false", "null")));
        assertNull(DeltaSparkAdapter.boundary(END.replace(":8", ":8.5")));
        assertNull(DeltaSparkAdapter.boundary(END.replace(":8", ":18446744073709551617")));
        assertThrows(IOException.class, () -> DeltaSparkAdapter.boundary("{"));
    }

    @Test void rejectCredentialsInEndpoint() {
        assertThrows(IllegalArgumentException.class, () -> new LakecursorDeltaSpark.Config(
                "http://user:password@localhost", "rollup", "/orders", null, false));
    }
}
