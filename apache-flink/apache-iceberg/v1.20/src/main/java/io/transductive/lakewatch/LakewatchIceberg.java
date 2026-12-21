package io.transductive.lakewatch;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.metrics.groups.SplitEnumeratorMetricGroup;
import org.apache.iceberg.flink.source.IcebergSource;
import org.apache.iceberg.flink.source.enumerator.IcebergEnumeratorState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.iceberg.flink.source.split.SplitRequestEvent;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiConsumer;

/**
 * Observes a streaming Iceberg source from its Flink coordinator.
 * The original assigner, worker readers, split serializer and enumerator state remain in use.
 * Keep the source UID stable when adding or removing this wrapper around a savepoint.
 * <pre>{@code
 * var watched = LakewatchIceberg.wrap(iceberg, "lakewatch", "orders-rollup");
 * var orders = env.fromSource(watched, watermarks, "Orders", rowType).uid("orders-source");
 * }</pre>
 * <p>The short form discovers the dataset and branch on the coordinator. Use
 * {@link #wrap(IcebergSource, LakewatchClient.Config)} to share an alias across catalogs.
 *
 * <p>Processing advances through consecutive completed plans. Metadata discovery can
 * reveal a newer head while workers still have open splits. Only an acknowledged
 * checkpoint can advance the recovery pointer. On restore a fresh execution reports
 * what the coordinator can establish from new plans.
 *
 * @param <T> element type produced by the wrapped source
 * @serial exclude
 */
public final class LakewatchIceberg<T> implements Source<T, IcebergSourceSplit, IcebergEnumeratorState> {
    private static final Logger LOG = LoggerFactory.getLogger(LakewatchIceberg.class);
    private final IcebergSource<T> source;
    private final String endpoint;
    private final String consumer;
    private final LakewatchClient.Config config;

    /**
     * Uses the planner's table name and branch without another catalog request.
     * Path-based tables use an Iceberg UUID label. Use the configuration overload
     * to supply a shared alias for readers with different catalog names.
     * @param <T> element type
     * @param source existing streaming source
     * @param endpoint Lakewatch server address
     * @param consumer stable name of this logical reader
     * @return a wrapper preserving the Iceberg source state format
     */
    public static <T> LakewatchIceberg<T> wrap(IcebergSource<T> source, String endpoint, String consumer) {
        ReportTransport.endpoint(endpoint);
        if (consumer.isBlank()) throw new IllegalArgumentException("Expected a reader name");
        return new LakewatchIceberg<>(source, endpoint, consumer, null);
    }

    /**
     * Wraps a source built with {@code streaming(true)} for use with {@code env.fromSource}.
     * The reference label must agree with the branch configured on the source.
     * <pre>{@code
     * var reader = new LakewatchClient.Config(
     *     "https://metrics.example.org/lakewatch/", "prod.sales.orders", "orders", "main");
     * var watched = LakewatchIceberg.wrap(iceberg, reader);
     * }</pre>
     * @param <T> element type
     * @param source existing Iceberg source
     * @param config stable reader identity and reporting endpoint
     * @return a source with the original state format
     */
    public static <T> LakewatchIceberg<T> wrap(IcebergSource<T> source, LakewatchClient.Config config) {
        return new LakewatchIceberg<>(source, config.endpoint(), config.consumer(), config);
    }

    private LakewatchIceberg(IcebergSource<T> source, String endpoint, String consumer, LakewatchClient.Config config) {
        this.endpoint = endpoint;
        this.consumer = consumer;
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

    // Both serializers and the state itself belong solely to Iceberg.
    @Override public SimpleVersionedSerializer<IcebergEnumeratorState> getEnumeratorCheckpointSerializer() {
        return source.getEnumeratorCheckpointSerializer();
    }

    @Override public SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> createEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context) {
        return new Coordinator(context, null);
    }

    @Override public SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> restoreEnumerator(
            SplitEnumeratorContext<IcebergSourceSplit> context, IcebergEnumeratorState state) {
        return new Coordinator(context, state);
    }

    private final class Coordinator implements SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState>,
            SplitEnumeratorContext<IcebergSourceSplit>, SupportsHandleExecutionAttemptSourceEvent {
        private final SplitEnumeratorContext<IcebergSourceSplit> context;
        private final SplitEnumerator<IcebergSourceSplit, IcebergEnumeratorState> delegate;
        private LakewatchClient client;
        private final SplitTracker tracker = new SplitTracker(p ->
                client.processed(p.revision(), null, null, null, p));
        private final LakewatchFlink.Barriers barriers = new LakewatchFlink.Barriers();
        private IcebergPlans plans;
        private boolean enabled = getBoundedness() == Boundedness.CONTINUOUS_UNBOUNDED;

        Coordinator(SplitEnumeratorContext<IcebergSourceSplit> context, IcebergEnumeratorState state) {
            this.context = context;
            delegate = state == null ? source.createEnumerator(this)
                    : source.restoreEnumerator(this, state);
            observe(() -> {
                plans = new IcebergPlans(delegate, config == null ? null : config.reference());
                client = new LakewatchClient(config == null ? plans.identify(endpoint, consumer) : config, "");
                if (state != null) {
                    tracker.beginRestore(context.currentParallelism(), state.pendingSplits().stream()
                            .filter(s -> s.status() == IcebergSourceSplitStatus.UNASSIGNED)
                            .map(s -> s.split().splitId()).toList());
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
                observe(() -> tracker.request(worker, request.finishedSplitIds()));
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

        @Override public IcebergEnumeratorState snapshotState(long id) throws Exception {
            IcebergEnumeratorState state = delegate.snapshotState(id);
            observe(() -> {
                if (tracker.processed() != null) barriers.capture(id, tracker.processed());
            });
            return state;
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
            try { delegate.close(); } finally { if (client != null) client.close(); }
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
