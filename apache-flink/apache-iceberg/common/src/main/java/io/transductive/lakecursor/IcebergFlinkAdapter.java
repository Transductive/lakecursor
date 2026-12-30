package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitStatus;
import org.apache.iceberg.flink.source.split.SplitRequestEvent;

import java.util.Collection;

/** Iceberg connector events and restore state for Flink 2.x. */
final class IcebergFlinkAdapter implements SourceAdapter<IcebergSourceSplit, IcebergEnumeratorState> {
    private final IcebergPlans plans;
    private final LakecursorClient client;

    IcebergFlinkAdapter(Object enumerator, String endpoint, String consumer, LakecursorClient.Config config)
            throws ReflectiveOperationException {
        plans = new IcebergPlans(enumerator, config == null ? null : config.reference());
        client = new LakecursorClient(config == null ? plans.identify(endpoint, consumer) : config, "");
    }

    @Override public String workerId(IcebergSourceSplit split) {
        return IcebergSplitIds.workerId(split);
    }

    @Override public Collection<String> pending(IcebergEnumeratorState state) {
        return state.pendingSplits().stream().filter(s -> s.status() == IcebergSourceSplitStatus.UNASSIGNED)
                .map(s -> workerId(s.split())).toList();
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
