package io.transductive.lakecursor;

import java.io.IOException;
import java.util.Map;

/** Delta versions form a contiguous log. Report only a bounded window and the reader's own position. */
final class DeltaSparkReports {
    private static final int WINDOW = 100;
    private final ReaderReport.Identity identity;
    private final ReportTransport transport;
    private final boolean checkpoints;
    private long head = -1;
    private long processed = -1;

    DeltaSparkReports(ReaderReport.Identity identity, ReportTransport transport, boolean checkpoints) {
        this.identity = identity;
        this.transport = transport;
        this.checkpoints = checkpoints;
    }

    boolean advance(long through, long latest, long time, Map<String, Object> metrics) throws IOException {
        if (through < 0 || through > latest || through < processed || latest < head) return false;
        long observed = System.currentTimeMillis();
        long first = Math.max(0, latest - (WINDOW - 1));
        if (through < first && through != processed && (through > head || through <= head - WINDOW)) observe(through, false, observed);
        if (latest > head) {
            for (long v = Math.max(first, head + 1); v < latest; v++) observe(v, false, observed);
            observe(latest, true, observed);
            head = latest;
        }
        if (processed == through) return true;
        String revision = Long.toString(through);
        metrics.put("revision", revision);
        transport.send(identity.event(ReaderReport.Kind.PROCESSED, time)
                .put("revision", revision).put("spark_batch", metrics).build());
        if (checkpoints) transport.send(identity.event(ReaderReport.Kind.CHECKPOINT, time)
                .put("revision", revision).build());
        processed = through;
        return true;
    }

    private void observe(long version, boolean newest, long time) throws IOException {
        var event = identity.event(ReaderReport.Kind.OBSERVED, time)
                .put("revision", Long.toString(version)).put("revision_type", "version")
                .put("observed_head", newest);
        if (version == 0) event.put("root", true);
        else event.put("parent", Long.toString(version - 1));
        transport.send(event.build());
    }
}
