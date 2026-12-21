package io.transductive.lakewatch;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.util.Collector;

import java.io.Serializable;
import java.util.TreeMap;

/**
 * Pass-through operator for an ordered reader. The application supplies real completion
 * boundaries. A split, row, or discovered head alone cannot establish snapshot completion.
 * Each subtask reports an independent position. Use {@link LakewatchIceberg} for the
 * source-wide view of parallel Iceberg splits.
 * @param <T> input and output element type
 * @serial exclude
 */
public final class LakewatchFlink<T> extends RichFlatMapFunction<T, T>
        implements CheckpointedFunction, CheckpointListener {

    /**
     * Interval completed at a record boundary.
     * @param revision last completed snapshot ID
     * @param bytes interval bytes or null
     * @param records interval records or null
     * @param durationMs elapsed milliseconds or null
     */
    public record Completion(String revision, Long bytes, Long records, Long durationMs) {}

    /**
     * Application-defined completion rule evaluated on the operator thread.
     * @param <T> input type
     */
    @FunctionalInterface
    public interface Boundary<T> extends Serializable {
        /**
         * Observes the next ordered record before forwarding it.
         * @param value record under consideration
         * @param reader client for optional discovery and progress reports
         * @return completed interval, or null while the snapshot is open
         * @throws Exception if the application cannot determine the boundary
         */
        Completion onRecord(T value, LakewatchClient reader) throws Exception;
    }

    private final LakewatchClient.Config config;
    private final Boundary<T> boundary;
    private transient LakewatchClient client;
    private transient String processed;
    private transient Barriers barriers;

    /**
     * Creates a pass-through operator with no persisted monitoring state.
     * @param config reader configuration available to the subtask
     * @param boundary serializable application rule
     */
    public LakewatchFlink(LakewatchClient.Config config, Boundary<T> boundary) {
        this.config = config;
        this.boundary = boundary;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        // Observe barriers without registering operator state.
        barriers = new Barriers();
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
    public void snapshotState(FunctionSnapshotContext context) {
        if (processed != null) barriers.capture(context.getCheckpointId(), processed);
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
