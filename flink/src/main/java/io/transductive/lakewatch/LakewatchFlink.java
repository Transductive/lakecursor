package io.transductive.lakewatch;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.util.Collector;

import java.io.Serializable;
import java.util.List;
import java.util.TreeMap;

/**
 * Pass-through operator for an ordered reader. The application supplies real completion
 * boundaries. A split, row, or discovered head alone cannot establish snapshot completion.
 */
public final class LakewatchFlink<T> extends RichFlatMapFunction<T, T>
        implements CheckpointedFunction, CheckpointListener {

    public record Completion(String revision, Long bytes, Long records, Long durationMs) {}

    @FunctionalInterface
    public interface Boundary<T> extends Serializable {
        /** Report discoveries and progress here. Return null until the snapshot is complete. */
        Completion onRecord(T value, LakewatchClient reader) throws Exception;
    }

    private final LakewatchClient.Config config;
    private final Boundary<T> boundary;
    private transient LakewatchClient client;
    private transient ListState<String> state;
    private transient String processed;
    private transient Barriers barriers;

    public LakewatchFlink(LakewatchClient.Config config, Boundary<T> boundary) {
        this.config = config;
        this.boundary = boundary;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        state = context.getOperatorStateStore().getListState(
                new ListStateDescriptor<>("lakewatch-processed", String.class));
        barriers = new Barriers();
        if (context.isRestored()) {
            var restored = state.get().iterator();
            if (restored.hasNext()) processed = restored.next();
            // A rescale can merge instances. Never guess a common recovery point.
            if (restored.hasNext()) processed = null;
        }
    }

    @Override
    public void open(OpenContext context) {
        String instance = "subtask-" + getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        client = new LakewatchClient(config, instance);
    }

    @Override
    public void flatMap(T value, Collector<T> out) throws Exception {
        Completion completion = boundary.onRecord(value, client);
        out.collect(value);
        if (completion != null) {
            processed = completion.revision();
            client.processed(processed, completion.bytes(), completion.records(), completion.durationMs());
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        if (processed != null) {
            state.update(List.of(processed));
            barriers.capture(context.getCheckpointId(), processed);
        } else {
            state.clear();
        }
    }

    @Override
    public void notifyCheckpointComplete(long id) {
        String revision = barriers.complete(id);
        if (revision != null) client.checkpoint(revision);
    }

    @Override
    public void notifyCheckpointAborted(long id) {
        barriers.abort(id);
    }

    @Override
    public void close() {
        if (client != null) client.close();
    }

    // An acknowledgement can arrive after more snapshots have been processed.
    static final class Barriers {
        private final TreeMap<Long, String> pending = new TreeMap<>();
        private String lastReported;

        void capture(long id, String revision) {
            pending.put(id, revision);
        }

        void abort(long id) {
            pending.remove(id);
        }

        String complete(long id) {
            String captured = pending.get(id);
            pending.headMap(id, true).clear();
            if (captured == null || captured.equals(lastReported)) return null;
            lastReported = captured;
            return captured;
        }
    }
}
