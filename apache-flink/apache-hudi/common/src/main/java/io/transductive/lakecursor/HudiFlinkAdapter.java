package io.transductive.lakecursor;

import org.apache.flink.api.connector.source.SourceEvent;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.source.HoodieSource;
import org.apache.hudi.source.enumerator.HoodieSplitEnumeratorState;
import org.apache.hudi.source.split.HoodieContinuousSplitBatch;
import org.apache.hudi.source.split.HoodieSourceSplit;
import org.apache.hudi.source.split.SplitRequestEvent;
import org.slf4j.LoggerFactory;

import java.util.Collection;

/** Hudi 1.2 Source V2 binding for Flink 2.x. */
final class HudiFlinkAdapter implements SourceAdapter<HoodieSourceSplit, HoodieSplitEnumeratorState> {
    private final HudiFlinkReporter client;

    HudiFlinkAdapter(LakecursorHudiFlink.Config config, HoodieTableMetaClient table) {
        client = new HudiFlinkReporter(config, table);
    }

    // Lazy so the explicit metadata overload never needs private field access.
    private static final class Metadata {
        static final java.lang.reflect.Field FIELD = resolve();

        static java.lang.reflect.Field resolve() {
            try {
                var field = HoodieSource.class.getDeclaredField("metaClient");
                if (field.trySetAccessible()) return field;
            } catch (ReflectiveOperationException | RuntimeException | LinkageError unavailable) {
                // A connector change must not prevent the job from running.
            }
            return null;
        }
    }

    static HoodieTableMetaClient metadata(HoodieSource<?> source) {
        try {
            if (Metadata.FIELD != null && Metadata.FIELD.get(source) instanceof HoodieTableMetaClient table) {
                return table;
            }
        } catch (IllegalAccessException | RuntimeException | LinkageError unavailable) {
            // Keep the native source usable.
        }
        LoggerFactory.getLogger(HudiFlinkAdapter.class).warn(
                "Lakecursor could not read Hudi metadata. Pass the metadata client explicitly to enable reporting.");
        return null;
    }

    @Override public Collection<String> pending(HoodieSplitEnumeratorState state) {
        return state.getPendingSplitStates().stream().map(s -> s.getSplit().splitId()).toList();
    }

    @Override public void discovered(Object result, SplitTracker tracker) {
        if (!(result instanceof HoodieContinuousSplitBatch batch) || batch.getSplits().isEmpty()) return;
        // The end instant is a requested time. Only the offset is a completion time.
        String offset = batch.getOffset();
        if (offset == null || !offset.matches("[0-9]{17}")) {
            throw new IllegalArgumentException("Missing Hudi completion time");
        }
        client.discovered(batch.getEndInstant(), offset);
        tracker.plan(offset, batch.getSplits().stream().map(HoodieSourceSplit::splitId).toList());
    }

    @Override public void acknowledge(SourceEvent event, int worker, SplitTracker tracker) {
        if (event instanceof SplitRequestEvent request) tracker.request(worker, request.finishedSplitIds());
    }

    @Override public void processed(SplitTracker.Progress p) { client.processed(p); }
    @Override public void progress(SplitTracker.Progress p) { client.progress(p); }
    @Override public void checkpoint(String revision) { client.checkpoint(revision); }
    @Override public void close() { client.close(); }
}
