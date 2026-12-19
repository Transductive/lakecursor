package io.transductive.lakewatch;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.iceberg.flink.source.split.SplitRequestEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

/** Decorates a streaming Iceberg source. Flink still runs the original readers and assigner. */
public final class LakewatchIceberg<T> implements Source<T, IcebergSourceSplit, LakewatchIceberg.Checkpoint> {
    private static final Logger LOG = LoggerFactory.getLogger(LakewatchIceberg.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private final IcebergSource<T> source;
    private final LakewatchClient.Config config;

    public static <T> LakewatchIceberg<T> wrap(IcebergSource<T> source, LakewatchClient.Config config) {
        return new LakewatchIceberg<>(source, config);
    }

    private LakewatchIceberg(IcebergSource<T> source, LakewatchClient.Config config) {
        this.source = source;
        this.config = config;
    }

    @Override public Boundedness getBoundedness() { return source.getBoundedness(); }
    @Override public SourceReader<T, IcebergSourceSplit> createReader(SourceReaderContext context) {
        return source.createReader(context);
    }
    @Override public SimpleVersionedSerializer<IcebergSourceSplit> getSplitSerializer() {
        return source.getSplitSerializer();
    }

    public record Checkpoint(IcebergEnumeratorState iceberg, byte[] progress) {}

    @Override public SimpleVersionedSerializer<Checkpoint> getEnumeratorCheckpointSerializer() {
        var delegate = source.getEnumeratorCheckpointSerializer();
        return new SimpleVersionedSerializer<>() {
            private static final int FORMAT = 1001;
            public int getVersion() { return FORMAT; }
            public byte[] serialize(Checkpoint state) throws IOException {
                byte[] nativeState = delegate.serialize(state.iceberg());
                return ByteBuffer.allocate(8 + nativeState.length + state.progress().length)
                        .putInt(delegate.getVersion()).putInt(nativeState.length)
                        .put(nativeState).put(state.progress()).array();
            }
            public Checkpoint deserialize(int version, byte[] data) throws IOException {
                if (version != FORMAT) return new Checkpoint(delegate.deserialize(version, data), new byte[0]);
                var buffer = ByteBuffer.wrap(data);
                if (buffer.remaining() < 8) throw new IOException("Incomplete coordinator checkpoint");
                int nativeVersion = buffer.getInt();
                int length = buffer.getInt();
                if (length < 0 || length > buffer.remaining()) throw new IOException("Invalid Iceberg state size");
                byte[] nativeState = new byte[length];
                buffer.get(nativeState);
                byte[] progress = new byte[buffer.remaining()];
                buffer.get(progress);
                return new Checkpoint(delegate.deserialize(nativeVersion, nativeState), progress);
            }
        };
    }

    @Override public SplitEnumerator<IcebergSourceSplit, Checkpoint> createEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context) {
        return new Coordinator(context, null);
    }

    @Override public SplitEnumerator<IcebergSourceSplit, Checkpoint> restoreEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context, Checkpoint state) {
        return new Coordinator(context, state);
    }

    private final class Coordinator implements SplitEnumerator<IcebergSourceSplit, Checkpoint>,
            SplitEnumeratorContext<IcebergSourceSplit>, SupportsHandleExecutionAttemptSourceEvent {
        private final SplitEnumeratorContext<IcebergSourceSplit> context;
        private final SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> delegate;
        private final LakewatchClient client = new LakewatchClient(config, "");
        private final SplitTracker tracker = new SplitTracker(p ->
                client.processed(p.revision(), null, null, null, p));
        private final LakewatchFlink.Barriers barriers = new LakewatchFlink.Barriers();
        private IcebergPlans plans;
        private boolean enabled = getBoundedness() == Boundedness.CONTINUOUS_UNBOUNDED;

        Coordinator(SplitEnumeratorContext<IcebergSourceSplit> context, Checkpoint state) {
            this.context = context;
            delegate = state == null ? source.createEnumerator(this)
                    : source.restoreEnumerator(this, state.iceberg());
            observe(() -> {
                plans = new IcebergPlans(delegate);
                if (state != null) {
                    if (state.progress().length == 0) {
                        throw new IllegalStateException("Cannot reconstruct open splits from an untracked checkpoint");
                    }
                    tracker.restore(JSON.readValue(state.progress(), SplitTracker.State.class));
                    if (tracker.processed() != null) {
                        client.processed(tracker.processed(), null, null, null);
                        client.checkpoint(tracker.processed());
                    }
                }
            });
        }

        // Never swallow a Flink or Iceberg exception. Only disable the observer on instrumentation failure.
        private void observe(Observation action) {
            if (!enabled) return;
            try {
                action.run();
            } catch (Exception | LinkageError error) {
                enabled = false;
                LOG.warn("Lakewatch reporting suspended. Iceberg continues reading.", error);
            }
        }

        @Override public void start() {
            delegate.start();
            if (enabled) {
                context.callAsync(() -> true, (ignored, error) -> observe(() -> {
                    var progress = tracker.takeProgress();
                    if (progress != null) client.progress(progress.revision(), null, progress);
                }), 0L, 250L);
            }
        }

        @Override public <R> void callAsync(Callable<R> task, BiConsumer<R, Throwable> handler,
                                            long delay, long period) {
            context.callAsync(task, (result, error) -> {
                if (result != null && error == null) observe(() -> plans.discovered(result, client, tracker));
                handler.accept(result, error);
            }, delay, period);
        }

        @Override public void assignSplits(SplitsAssignment<IcebergSourceSplit> assignment) {
            context.assignSplits(assignment);
            observe(() -> assignment.assignment().forEach((worker, splits) ->
                    splits.forEach(split -> tracker.assign(worker, split.splitId()))));
        }

        @Override public void addSplitsBack(List<IcebergSourceSplit> splits, int worker) {
            observe(() -> splits.forEach(split -> tracker.returned(worker, split.splitId())));
            delegate.addSplitsBack(splits, worker);
        }

        private void acknowledge(int worker, SourceEvent event) {
            if (event instanceof SplitRequestEvent request) {
                observe(() -> request.finishedSplitIds().forEach(id -> tracker.acknowledge(worker, id)));
            }
        }
        @Override public void handleSourceEvent(int worker, SourceEvent event) {
            acknowledge(worker, event);
            delegate.handleSourceEvent(worker, event);
        }
        @Override public void handleSourceEvent(int worker, int attempt, SourceEvent event) {
            acknowledge(worker, event);
            ((SupportsHandleExecutionAttemptSourceEvent) delegate).handleSourceEvent(worker, attempt, event);
        }

        @Override public Checkpoint snapshotState(long id) throws Exception {
            var nativeState = delegate.snapshotState(id);
            if (enabled) {
                try {
                    if (tracker.processed() != null) barriers.capture(id, tracker.processed());
                    return new Checkpoint(nativeState, JSON.writeValueAsBytes(tracker.snapshot()));
                } catch (Exception failure) {
                    LOG.warn("Lakewatch could not save progress", failure);
                }
            }
            return new Checkpoint(nativeState, new byte[0]);
        }
        @Override public void notifyCheckpointComplete(long id) throws Exception {
            delegate.notifyCheckpointComplete(id);
            observe(() -> {
                String revision = barriers.complete(id);
                if (revision != null) client.checkpoint(revision);
            });
        }
        @Override public void notifyCheckpointAborted(long id) throws Exception {
            delegate.notifyCheckpointAborted(id);
            barriers.abort(id);
        }
        @Override public void close() throws IOException {
            enabled = false;
            try { delegate.close(); } finally { client.close(); }
        }

        @Override public void addReader(int id) { delegate.addReader(id); }
        @Override public void handleSplitRequest(int id, String host) { delegate.handleSplitRequest(id, host); }
        @Override public SplitEnumeratorMetricGroup metricGroup() { return context.metricGroup(); }
        @Override public int currentParallelism() { return context.currentParallelism(); }
        @Override public Map<Integer, ReaderInfo> registeredReaders() { return context.registeredReaders(); }
        @Override public Map<Integer, Map<Integer, ReaderInfo>> registeredReadersOfAttempts() {
            return context.registeredReadersOfAttempts();
        }
        @Override public void signalNoMoreSplits(int worker) { context.signalNoMoreSplits(worker); }
        @Override public void sendEventToSourceReader(int worker, SourceEvent event) {
            context.sendEventToSourceReader(worker, event);
        }
        @Override public void sendEventToSourceReader(int worker, int attempt, SourceEvent event) {
            context.sendEventToSourceReader(worker, attempt, event);
        }
        @Override public void setIsProcessingBacklog(boolean backlog) { context.setIsProcessingBacklog(backlog); }
        @Override public void runInCoordinatorThread(Runnable action) { context.runInCoordinatorThread(action); }
        @Override public <R> void callAsync(Callable<R> task, BiConsumer<R, Throwable> handler) {
            context.callAsync(task, handler);
        }
    }

    @FunctionalInterface
    private interface Observation { void run() throws Exception; }
}
