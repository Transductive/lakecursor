package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitStatus;
import org.apache.iceberg.flink.source.split.SplitRequestEvent;

import java.util.Collection;

/** Iceberg 1.10 connector events and restore state for Flink 1.20. */
final class Iceberg120Adapter implements SourceAdapter<IcebergEnumeratorState> {
    private final IcebergPlans plans;
    private final LakecursorClient client;

    Iceberg120Adapter(Object enumerator, String endpoint, String consumer, LakecursorClient.Config config)
            throws ReflectiveOperationException {
        plans = new IcebergPlans(enumerator, config == null ? null : config.reference());
        client = new LakecursorClient(config == null ? plans.identify(endpoint, consumer) : config, "");
    }

    @Override public Collection<String> pending(IcebergEnumeratorState state) {
        return state.pendingSplits().stream().filter(s -> s.status() == IcebergSourceSplitStatus.UNASSIGNED)
                .map(s -> s.split().splitId()).toList();
    }

    @Override public void discovered(Object result, SplitTracker tracker) throws ReflectiveOperationException {
        plans.discovered(result, client, tracker);
    }

    @Override public void acknowledge(SourceEvent event, int worker, SplitTracker tracker) {
        if (event instanceof SplitRequestEvent request) tracker.request(worker, request.finishedSplitIds());
    }

    @Override public void processed(SplitTracker.Progress p) {
        client.processed(p.revision(), null, null, null, p);
    }

    @Override public void progress(SplitTracker.Progress p) { client.progress(p.revision(), null, p); }
    @Override public void checkpoint(String revision) { client.checkpoint(revision); }
    @Override public void close() { client.close(); }
}
