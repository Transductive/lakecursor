package io.transductive.lakecursor.grpc;

import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class GrpcReportsTest {
    @Test void protobufPreservesOptionalZerosAndOpaqueIds() {
        var event = GrpcReports.protobuf(Map.of("type", "consumer.processed",
                "revision", "9223372036854775807", "processed_bytes", 0L,
                "spark_batch", Map.of("batch_id", 7L, "file_position", 0L,
                        "engine_version", "4.1.4", "input_rows_per_second", 0.5)));
        assertEquals("consumer.processed", event.getKind());
        assertEquals("9223372036854775807", event.getRevision());
        assertTrue(event.hasProcessedBytes());
        assertFalse(event.hasProcessedRecords());
        assertEquals("4.1.4", event.getSparkBatch().getEngineVersion());
        assertTrue(event.getSparkBatch().hasFilePosition());
        assertFalse(event.getSparkBatch().hasInputRows());
        assertEquals(0.5, event.getSparkBatch().getInputRowsPerSecond());
    }
}
