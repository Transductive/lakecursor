package io.transductive.lakecursor;

import io.transductive.lakecursor.IcebergProgress.Offset;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class IcebergProgressTest {
    private static final String SAMPLE = """
            {"version":1,"snapshot_id":9223372036854775806,"position":2,"scan_all_files":false}
            """;

    @Test void preservesLongIdsAndUsesExclusiveFilePosition() throws Exception {
        var offset = Offset.parse(SAMPLE);
        assertEquals(9223372036854775806L, offset.snapshot());
        assertTrue(offset.complete("2"));
        assertFalse(offset.complete("3"));
        assertFalse(offset.complete(null));
        assertFalse(new Offset(1, 0).complete("0"));
    }

    @Test void rejectsUnrecognizedAndNonIncrementalOffsets() throws Exception {
        assertNull(Offset.parse(null));
        assertNull(Offset.parse("{}"));
        assertNull(Offset.parse(SAMPLE.replace("false", "true")));
        assertNull(Offset.parse(SAMPLE.replace("9223372036854775806", "-1")));
        assertNull(Offset.parse(SAMPLE.replace("9223372036854775806", "9223372036854775808")));
        assertNull(Offset.parse(SAMPLE.replace(":1,", ":2,")));
        assertNull(Offset.parse(SAMPLE.replace(":2,", ":1.5,")));
    }
}
